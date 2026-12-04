-- A single Redis primary owns the task ledger and queue indices.
local op, id = ARGV[1], ARGV[2]
local clock = redis.call('TIME')
local now = tonumber(clock[1])*1000 + math.floor(tonumber(clock[2])/1000)
local function key(i) return 'slo:task:' .. i end
local function load_task(i)
    local value = redis.call('GET', key(i))
    if value then return cjson.decode(value) end
end
local function save(t) redis.call('SET', key(t.task_id), cjson.encode(t)) end
local function queue(t)
    return 'slo:q:'..t.execution_pool..':'..t.service_class..':'..t.urgency
end
local function count(t) return 'slo:active:'..t.execution_pool end
local function classify(t)
    local start, run = t.latest_start_ms, t.estimated_runtime_ms
    local slack = start - now
    if slack < 0 then return 'at_risk' end
    if 4*slack <= run then return 'urgent', start+1 end
    if slack <= run then return 'normal', start-math.floor(run/4) end
    return 'relaxed', start-run
end
-- The planner and the real claimant choose from the same per-class ordering.
-- Store only scheduling metadata here so request bodies never enter the simulation.
local weights = {interactive=4, standard=2, batch=1}
local classes = {'interactive','standard','batch'}
local function waiting(g) return 'slo:group:waiting:'..g end
local function running(g) return 'slo:group:running:'..g end
local function ledger(g) return 'slo:group:service:'..g end
local function brief(t)
    return {id=t.task_id, class=t.service_class, pool=t.execution_pool,
            latest=t.latest_start_ms, cost=t.estimated_runtime_ms, margin=t.safety_margin_ms}
end
local function index_wait(t)
    redis.call('HSET',waiting(t.resource_group),t.task_id,cjson.encode(brief(t)))
end
local function plan(g, slots, candidate, eligible)
    local lists, used = {}, {}
    local floor = tonumber(redis.call('HGET',ledger(g),'floor') or 0)
    for _,c in ipairs(classes) do
        lists[c]={}
        used[c]=math.max(floor,tonumber(redis.call('HGET',ledger(g),c) or 0))
    end
    local function add(j)
        if j.latest >= now and (not eligible or eligible[j.pool]) then
            table.insert(lists[j.class],j)
        end
    end
    for _,v in ipairs(redis.call('HVALS',waiting(g))) do add(cjson.decode(v)) end
    if candidate then add(brief(candidate)) end
    for _,c in ipairs(classes) do
        table.sort(lists[c],function(a,b)
            if a.latest==b.latest then return a.id>b.id end
            return a.latest>b.latest
        end)
    end
    local free = {}
    local busy=redis.call('ZRANGE',running(g),0,-1,'WITHSCORES')
    if #busy/2>slots then return nil,'capacity_changed' end
    for i=2,#busy,2 do free[#free+1]=math.max(now+100,tonumber(busy[i])) end
    while #free<slots do free[#free+1]=now end
    local predicted
    while true do
        local best,cls
        for _,c in ipairs(classes) do
            local head=lists[c][#lists[c]]
            if head and (not best or used[c]<used[cls] or
                (used[c]==used[cls] and head.latest<best.latest)) then
                best,cls=head,c
            end
        end
        if not best then break end
        if not candidate then return best,used[cls] end
        local k=1
        for i=2,#free do if free[i]<free[k] then k=i end end
        if free[k]>best.latest then return nil,'queue_deadline_infeasible' end
        if best.id==candidate.task_id then predicted=free[k] end
        free[k]=free[k]+best.cost+best.margin
        floor=used[cls]
        used[cls]=floor+best.cost/weights[cls]
        for _,c in ipairs(classes) do used[c]=math.max(floor,used[c]) end
        table.remove(lists[cls])
    end
    return predicted
end
local function enqueue(t, urgency, due)
    t.queued_since_ms = t.queued_since_ms or now
    index_wait(t)
    t.state, t.urgency = 'queued', urgency
    redis.call('ZADD', queue(t), t.latest_start_ms, t.task_id)
    redis.call('ZADD', 'slo:due', due, t.task_id)
    save(t)
end
local function unlink_queue(t)
    redis.call('HDEL',waiting(t.resource_group),t.task_id)
    redis.call('ZREM', queue(t), t.task_id)
    redis.call('ZREM', 'slo:due', t.task_id)
end
local function finish(t, state)
    redis.call('ZREM',running(t.resource_group),t.task_id)
    t.state, t.finished_at_ms = state, now
    t.lease_token, t.lease_until_ms = nil, nil
    redis.call('DECR', count(t))
    save(t)
    redis.call('EXPIRE', key(t.task_id), 86400)
    if t.idem then redis.call('EXPIRE', t.idem, 86400) end
end
local function response(code, val) return {code, cjson.encode(val)} end
local function fail(code, msg) return response(code, {error=msg}) end
local function refresh(t)
    unlink_queue(t)
    local urgency, due = classify(t)
    if due then enqueue(t, urgency, due) else
        t.urgency = urgency
        finish(t, 'expired')
    end
end
if op == 'migrate' then
    local mapping=cjson.decode(ARGV[3])
    for _,idx in ipairs({'slo:due','slo:leases'}) do
        for _,i in ipairs(redis.call('ZRANGE',idx,0,-1)) do
            local t=load_task(i)
            if t and not t.resource_group then
                t.resource_group=mapping[t.execution_pool]
                if t.state=='queued' then
                    t.queued_since_ms=t.ingress_time_ms
                    index_wait(t)
                else
                    redis.call('ZADD',running(t.resource_group),now+t.estimated_runtime_ms+t.safety_margin_ms,i)
                end
                save(t)
            end
        end
    end
    return response(200,{})
end
if op == 'submit' then
    local t, limit = cjson.decode(ARGV[3]), tonumber(ARGV[4])
    if t.idem then
        local prior = redis.call('GET', t.idem)
        if prior then
            local original = load_task(prior)
            if original.fingerprint ~= t.fingerprint then return fail(409, 'idempotency_conflict') end
            return response(200, original)
        end
    end
    local urgency, due = classify(t)
    if not due then return fail(422, 'deadline_infeasible') end
    if tonumber(redis.call('GET', count(t)) or '0') >= limit then return fail(429, 'pool_full') end
    local start,reason=plan(t.resource_group,tonumber(ARGV[5]),t)
    if not start then return fail(429,reason) end
    t.predicted_start_ms=start
    t.predicted_queue_ms=start-now
    t.predicted_finish_ms=start+t.estimated_runtime_ms+t.safety_margin_ms
    t.enqueued_at_ms=now
    redis.call('INCR', count(t))
    if t.idem then redis.call('SET', t.idem, id) end
    enqueue(t, urgency, due)
    return response(202, t)
end
if op == 'tick' then
    for _, i in ipairs(redis.call('ZRANGEBYSCORE','slo:due','-inf',now,'LIMIT',0,128)) do
        refresh(load_task(i))
    end
    for _, i in ipairs(redis.call('ZRANGEBYSCORE','slo:leases','-inf',now,'LIMIT',0,128)) do
        local t = load_task(i)
        redis.call('ZREM','slo:leases',i)
        redis.call('ZREM',running(t.resource_group),i)
        t.lease_token, t.lease_until_ms = nil, nil
        refresh(t)
    end
    return response(200, {})
end
if op == 'claim' then
    local group,token,slots=id,ARGV[3],tonumber(ARGV[5])
    if redis.call('ZCARD',running(group))>=slots then return fail(409,'group_full') end
    local eligible={}
    for _,pool in ipairs(cjson.decode(ARGV[6])) do eligible[pool]=true end
    local job,service=plan(group,slots,nil,eligible)
    if not job then return fail(404,'empty_pool') end
    local best=load_task(job.id)
    best.started_at_ms=best.started_at_ms or now
    best.last_started_ms=now
    best.queue_wait_ms=(best.queue_wait_ms or 0)+now-(best.queued_since_ms or best.ingress_time_ms)
    best.queued_since_ms=nil
    redis.call('ZADD',running(group),now+job.cost+job.margin,best.task_id)
    unlink_queue(best)
    best.state, best.lease_token = 'running', token
    best.lease_until_ms = now + tonumber(ARGV[4])
    best.attempt = (best.attempt or 0)+1
    redis.call('ZADD','slo:leases',best.lease_until_ms,best.task_id)
    redis.call('HSET',ledger(group),'floor',service,best.service_class,service+best.estimated_runtime_ms/weights[best.service_class])
    save(best)
    return response(200,best)
end
local t = load_task(id)
if not t then return fail(404,'task_not_found') end
if op == 'get' then
    if t.state=='queued' then refresh(t) end
elseif op == 'cancel' then
    if t.state=='queued' then unlink_queue(t); finish(t,'cancelled')
    elseif t.state~='cancelled' then return fail(409,'task_not_queued') end
elseif op == 'complete' or op == 'renew' then
    if t.state~='running' or t.lease_token~=ARGV[3] or t.lease_until_ms<=now then
        return fail(409,'invalid_lease')
    end
    if op=='renew' then
        t.lease_until_ms=now+tonumber(ARGV[4])
        redis.call('ZADD','slo:leases',t.lease_until_ms,id)
        save(t)
    else
        redis.call('ZREM','slo:leases',id)
        if ARGV[5] and ARGV[5] ~= '' then t.routing_result_json = ARGV[5] end
        finish(t,ARGV[4])
    end
end
return response(200,t)

