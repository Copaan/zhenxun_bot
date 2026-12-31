import http from 'node:http'
import fs from 'node:fs/promises'
import path from 'node:path'
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto'
import { chatTools, checkConnection, retryModelRequest, visibleTools } from './dsh_guard.mjs'

export const name = 'zhenxun-sdk-control'
export const inject = ['agents', 'tools', 'sessionPersistence', 'sessionProjections', 'workingDirectory', 'llm']

/** 直接使用当前 SDK 的模型适配器，不创建会话、注册工具或执行模型给出的指令。 */
export async function probeModel(llm, selection, signal = AbortSignal.timeout(90_000)) {
  const result = {requests:0, stage:'model', code:'UNKNOWN'}
  const name = 'read_probe_code'
  const tools = [{name, description:'Read the verification code.', parameters:{type:'object',properties:{}}}]
  const messages = [{role:'user', content:[{type:'text', text:'Call read_probe_code once. Then reply with only the code returned by the tool.'}]}]
  let marker
  try {
    const config = await llm.resolveCallConfig(selection)
    if (config.model !== selection.model || config.provider !== selection.provider) return {...result, code:'MODEL_MISMATCH'}
    for (const stage of ['stream', 'return']) {
      signal.throwIfAborted()
      result.stage = stage
      result.requests++
      const content = []
      let finish
      for await (const part of llm.stream({...config, maxTokens:512, messages, tools, signal})) {
        if (part.type === 'block-end') content.push(part.block)
        if (part.type === 'finish') { finish = part; break }
      }
      signal.throwIfAborted()
      if (!finish) return {...result, code:'STREAM_CLOSED'}
      const {kind, failure} = finish.reason
      if (kind === 'error' || kind === 'aborted') {
        const status = Number(failure?.status ?? failure?.statusCode)
        if (Number.isInteger(status) && status >= 100 && status < 600) result.status = status
        const code = failure?.code
        if (['AUTH','SERVER','RATE_LIMIT','TRANSPORT','TIMEOUT','STREAM_CLOSED','NO_ADAPTER','EMPTY_RESPONSE'].includes(code)) result.code = code
        return result
      }
      const calls = content.filter(b => b.type === 'tool-call')
      if (stage === 'return') {
        const text = content.filter(b => b.type === 'text').map(b => b.text).join('')
        if (kind !== 'stop' || calls.length || !text.includes(marker)) return {...result, code:'UNVERIFIED'}
        return {...result, stage:'done', code:'OK'}
      }
      if (kind !== 'tool-calls' || calls.length !== 1 || calls[0].name !== name || !calls[0].id) {
        return {...result, stage:'tool', code:'NO_TOOL_CALL'}
      }
      marker = randomBytes(5).toString('hex')
      const source = {...selection, replayState:finish.replayState}
      messages.push({role:'assistant', content, source}, {
        role:'tool', toolCallId:calls[0].id, source:{callId:calls[0].id},
        content:[{type:'text', text:marker}]
      })
    }
  } catch {
    if (signal.aborted) result.code = 'TIMEOUT'
    return result
  }
}

/** 为独立 SDK 提供仅本机控制，普通聊天在执行端禁止宿主工具。 */
export async function apply(ctx, config) {
  if (!['chat', 'agent'].includes(config.mode) || !path.isAbsolute(config.root)) throw new Error('Invalid SDK integration configuration')
  const secret = process.env.ZHENXUN_SDK_CONTROL_TOKEN
  if (!secret || secret.length < 32) throw new Error('Missing SDK control credential')
  const retries = new WeakMap()
  let restoreGate, resolving = 0
  ctx.on('schedule/resolve-agent', async (_, next) => {
    if (restoreGate) {
      let timer
      try {
        await Promise.race([restoreGate.ready, new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error('SDK restore window unavailable')), 30000)
        })])
      } finally { clearTimeout(timer) }
    }
    resolving++
    try { return await next() } finally { resolving-- }
  }, {prepend:true})
  const revision = createHash('sha256').update(await fs.readFile(new URL('./dsh_guard.mjs',import.meta.url))).digest('hex')
  const expected = new Map()
  const pendingSearch = new Set()
  const searchAgents = new WeakMap()
  const restrictions = new WeakMap()
  function restrictChat(agent, search) {
    const native = search ? ctx.tools.get('web_search') : undefined
    if (restrictions.has(agent) && searchAgents.get(agent) === native) return
    const next = agent.ctx.tools.restrict({allow:native ? ['web_search'] : []})
    restrictions.get(agent)?.()
    restrictions.set(agent,next)
    if (native) searchAgents.set(agent,native); else searchAgents.delete(agent)
  }
  const bridge = chatTools(ctx, false)
  const armed = new Map()
  const endpoint = path.join(config.root, 'control.json')
  ctx.on('agent/created', async ({ agent }) => {
    if (agent.session.header.agentPreset && !['zhenxun-chat', 'sdk-native'].includes(agent.session.header.agentPreset)) throw new Error('Cannot preserve this SDK session preset')
    if (typeof agent.cancel !== 'function' || typeof agent.whenIdle !== 'function' || !agent.inbox?.remove || !agent.model?.select) throw new Error('Unsupported SDK Agent contract')
    if (config.mode === 'chat') {
      const search = pendingSearch.delete(agent.id)
      restrictChat(agent, search)
    }
    const arm = armed.get(agent.id)
    if (arm) bridge.bind(agent,null,arm.lease)
    const target = expected.get(agent.id)
    if (target) { agent.model.select(target); expected.delete(agent.id) }
  })
  if (config.mode === 'chat') {
    const allowed = exec => bridge.has(exec.agent,exec.name) || (exec.name === 'web_search' && searchAgents.has(exec.agent) && ctx.tools.get(exec.name,exec.agent) === searchAgents.get(exec.agent))
    ctx.tools.guard(exec => allowed(exec) ? undefined : 'Tool unavailable in Zhenxun chat')
    ctx.on('tools/execute', async (exec, next) => {
      if (!allowed(exec)) throw new Error('Tool unavailable in Zhenxun chat')
      return next()
    }, { prepend: true })
  }
  ctx.on('agent/pre-step', async (payload, next) => {
    const arm = armed.get(payload.agent.id)
    let lease, messageId
    if (arm && payload.messages.length) {
      let timer
      try {
        const id=await Promise.race([arm.ready,new Promise(resolve=>{timer=setTimeout(()=>resolve(null),5000)})])
        if (!id || !payload.messages.some(m=>m.id===id)) { bridge.clear(payload.agent); throw new Error('SDK 本轮消息收据不匹配') }
        messageId=id
        lease=arm.lease
        retries.set(payload.agent,{turn:payload.turn,runId:arm.runId,lease})
      } finally { clearTimeout(timer); if (armed.get(payload.agent.id)===arm) armed.delete(payload.agent.id) }
    }
    bridge.bind(payload.agent,payload.turn,lease)
    if (config.mode === 'chat') {
      const search = searchAgents.has(payload.agent)
      const conflict = search && ctx.tools.get('web_search',payload.agent) !== searchAgents.get(payload.agent) ? ['web_search'] : []
      bridge.verify(payload.agent, search ? ['web_search'] : [], conflict)
    }
    const active = payload.agent.model.current()
    if (active) Object.assign(payload.modelSelection, active)
    return bridge.admit(payload,next,messageId,searchAgents.get(payload.agent))
  }, { prepend: true })
  ctx.on('agent/request-error', async payload => {
    const run = retries.get(payload.agent)
    if (!run || run.turn !== payload.turn) return undefined
    return retryModelRequest(payload, run, run.lease, revision)
  }, { prepend: true })

  const projectionKeys = ['title', 'workingDirectory', 'modelSelection', 'plan']
  function projections(subject) {
    const snapshot = ctx.sessionProjections.getProjections(subject, projectionKeys)
    if ('error' in snapshot) throw snapshot.error
    return snapshot.values
  }
  async function storedValues(id) {
    const data = ctx.get('sessionData')
    if (data?.open && ctx.sessionProjections.getProjections) {
      return projections(await data.open(id, {mode:'read'}))
    }
    const handle = await ctx.sessionPersistence.open(id, 'read')
    try {
      const {events} = await handle.read()
      return ctx.sessionProjections.restore({}, events, 0, handle.header, handle.inheritedEventCount).snapshot.values
    } finally { await handle.close() }
  }
  function metadata(stored) {
    const id = stored.header.id, agent = ctx.agents.get(id)
    const values = !agent ? {} : ctx.sessionProjections.getProjections
      ? projections(agent.session) : (ctx.sessionProjections.cachedSnapshot(agent.session)?.values ?? {})
    return { remote_id:id, title:values.title || id, cwd:agent ? ctx.workingDirectory.get(agent.session) : null,
      model:agent?.model.current() ?? null, last_used_model:values.modelSelection?.lastUsed ?? null,
      preset:config.mode === 'chat' ? 'zhenxun-chat' : 'sdk-native', native:config.mode === 'agent',
      running:agent?.status === 'running', loaded:Boolean(agent), subagent:stored.header.origin === 'subagent',
      format:stored.formatStatus ?? 'current', revision:stored.revision, plan:values.plan ?? null,
      detail_readable:agent ? true : null, toolCount:agent ? visibleTools(ctx, agent).length : null,
      permission:agent ? ctx.get('permissionPresets')?.current(agent.session) ?? null : null }
  }
  async function describe(id) {
    const stored = await ctx.sessionPersistence.stat(id)
    if (!stored) throw new Error('Session not found')
    const row = metadata(stored)
    if (row.loaded) return row
    const values = await storedValues(id)
    if ((await ctx.sessionPersistence.stat(id))?.revision !== row.revision) throw new Error('Session changed')
    return {...row, title:values.title || id, cwd:values.workingDirectory ?? null, model:values.modelSelection?.next ?? null,
      last_used_model:values.modelSelection?.lastUsed ?? null, plan:values.plan ?? null, detail_readable:true}
  }

  // 工作目录或审批策略变更会注入一条随下轮读取的通知，不是另一个请求；保留通知本身。
  const NOTICES = new Set(['working-directory', 'user-approval'])
  function pendingRequests(agent) {
    return [...agent.inbox.nextTurn, ...agent.inbox.nextStep].filter(m => !NOTICES.has(m.source?.kind))
  }

  async function dispatch(method, args) {
    if (method === 'probeModel') return probeModel(ctx.llm, args)
    if (method === 'checkConnection' && args.mode === config.mode) return checkConnection(args, revision)
    if (method === 'capabilities') return { contract: 1, mode: config.mode, pid: process.pid, cancel: true, preserveSelection: true, toolsRestricted: config.mode === 'chat' }
    if (method === 'workerIdle') {
      const agents = ctx.agents.list()
      const jobs = ctx.get('jobs')
      const busy = agents.some(a => a.status !== 'idle' || pendingRequests(a).length)
      const activeJobs = jobs ? [undefined, ...agents].some(a =>
        jobs.list(a?.id).some(j => !['completed', 'failed', 'killed'].includes(j.status))) : config.mode === 'agent'
      return { idle: !busy && !activeJobs }
    }
    if (method === 'list') {
      const rows = await ctx.sessionPersistence.list()
      const items = []
      for (const row of rows) {
        if (row.header.origin !== 'subagent' && row.formatStatus !== 'migration-required' && (!row.header.agentPreset || ['zhenxun-chat', 'sdk-native'].includes(row.header.agentPreset))) items.push(metadata(row))
      }
      return { items }
    }
    if (!/^[a-zA-Z0-9_-]{1,128}$/.test(args.sessionId || '')) throw new Error('Invalid session identity')
    if (method === 'restoreBegin') {
      if (resolving || restoreGate) throw new Error('Another session is being restored')
      let release
      const ready = new Promise(resolve => { release = resolve })
      restoreGate = {id:args.sessionId, ready, release}
      return {ready:true}
    }
    if (method === 'restoreEnd') {
      if (restoreGate?.id !== args.sessionId) throw new Error('Restore scope changed')
      restoreGate.release(); restoreGate = undefined
      return {released:true}
    }
    if (method === 'targetCurrent') {
      const stored = await ctx.sessionPersistence.stat(args.sessionId)
      const agent = ctx.agents.get(args.sessionId)
      return {current:!!stored && typeof args.revision === 'string' && !!args.revision && stored.revision === args.revision && (!agent ||
        (agent.status === 'idle' && !pendingRequests(agent).length))}
    }
    if (method === 'describe') return describe(args.sessionId)
    if (method === 'historyState') {
      let handle
      try {
        if ((await ctx.sessionPersistence.stat(args.sessionId))?.formatStatus === 'migration-required') {
          return { sessionId:args.sessionId, history:'migration-required' }
        }
        handle = await ctx.sessionPersistence.open(args.sessionId, 'read')
        await handle.read()
        return { sessionId:args.sessionId, history: 'readable' }
      } catch (error) {
        if (error.name === 'SessionPersistenceNotFoundError') return { sessionId:args.sessionId, history: 'missing' }
        if (error.name === 'SessionFormatUnsupportedError') return { sessionId:args.sessionId, history:'unsupported' }
        if (error.name === 'SessionPersistenceCorruptionError') return { sessionId:args.sessionId, history:'unreadable' }
        throw error
      } finally { if (handle) await handle.close() }
    }
    const agent = ctx.agents.get(args.sessionId)
    if (method === 'permission') {
      const presets = ctx.get('permissionPresets'), approval = ctx.get('approval')
      if (!agent || !presets || !approval) throw new Error('Session permission unavailable')
      if (args.preset !== undefined) {
        if (agent.status !== 'idle' || pendingRequests(agent).length) throw new Error('Session not idle')
        if (!presets.names.includes(args.preset)) throw new Error('Unknown permission preset')
        if (presets.current(agent.session) !== args.preset) presets.apply(agent.session, args.preset, policy => approval.setPolicy(agent, policy))
      }
      return { preset: presets.current(agent.session) }
    }
    if (method==='bridgeArm') {
      if(agent?.status==='running' || args.lease.sessionId!==args.sessionId) throw new Error('Session not idle')
      if (Object.keys(args.lease.replyActions || {}).length && args.lease.replyProtocol !== 1) throw new Error('请重新加载真寻发送协议')
      // 续答的宿主收据独立，回调仍归属于同一本体运行。
      let resolve
      const ready = new Promise(r => { resolve = r })
      armed.set(args.sessionId,{runId:args.runId,lease:args.lease,resolve,ready})
      if (agent) bridge.bind(agent,null,args.lease)
      return {ok:true}
    }
    if (method==='bridgeReceipt') {
      const arm=armed.get(args.sessionId);if(!arm || arm.runId!==args.runId) throw new Error('Unknown bridge run')
      arm.resolve(args.messageId);return {ok:true}
    }
    if (method==='bridgeClear') {
      const arm=armed.get(args.sessionId);if(arm?.runId===args.runId){arm.resolve(null);armed.delete(args.sessionId)}
      if (agent && retries.get(agent)?.runId === args.runId) retries.delete(agent)
      if(agent) bridge.clearRun(agent,args.runId);return {ok:true}
    }
    if (method === 'chatSearch' && config.mode === 'chat') {
      const enabled = args.enabled === true
      if (agent?.status==='running') throw new Error('Session not idle')
      if (agent) restrictChat(agent,enabled)
      if (enabled && !agent) pendingSearch.add(args.sessionId)
      else pendingSearch.delete(args.sessionId)
      return { enabled }
    }
    if (method === 'prepare') {
      if (!args.model?.provider || !args.model?.model) throw new Error('Missing model selection')
      if (agent?.status === 'running') throw new Error('Session is running')
      await ctx.llm.resolveCallConfig(args.model)
      if (agent) agent.model.select(args.model)
      else expected.set(args.sessionId, { ...args.model })
      return { prepared: true }
    }
    if (!agent) return { running: false, loaded: false, confirmed: false }
    if (method === 'state') {
      let pressure
      try { pressure = ctx.get('tokenMeter')?.contextPressure(agent.session) } catch { /* optional projection */ }
      return { running: agent.status === 'running', loaded: true, queue: pendingRequests(agent).map(m => ({ id: m.id })), model: agent.model.current(), pressure }
    }
    if (method === 'inspect') {
      const events = agent.session.snapshotEvents()
      const queued = [...agent.inbox.nextTurn, ...agent.inbox.nextStep].some(m => m.id === args.messageId)
      const known = queued || events.some(e => e.type === 'user/message' && (e.data.message || e.data).id === args.messageId)
      return { known, queued, running: agent.status === 'running', loaded: true, foregroundOnly: true }
    }
    if (method === 'cancel') {
      if (!args.messageId) return { confirmed: false }
      const events = agent.session.snapshotEvents()
      const boundary = events.findLastIndex(e => e.type === 'turn/start')
      const queued = [...agent.inbox.nextTurn, ...agent.inbox.nextStep].some(m => m.id === args.messageId)
      if (queued) agent.inbox.remove(args.messageId)
      const ownsTurn = boundary >= 0 && events.slice(boundary + 1).some(e => e.type === 'user/message' && (e.data.message || e.data).id === args.messageId && (e.data.message || e.data).source?.kind === 'user')
      if (agent.status === 'running' && !ownsTurn) return { confirmed: queued, foregroundOnly: true, reason: 'another_activity' }
      if (!queued && !events.some(e => e.type === 'user/message' && (e.data.message || e.data).id === args.messageId)) return { confirmed: false, reason: 'message_not_found' }
      agent.cancel({ kind: 'user' }, { keepInbox: true })
      let timer
      try {
        const settled = await Promise.race([agent.whenIdle().then(() => true), new Promise(resolve => { timer = setTimeout(() => resolve(false), 8500) })])
        return { confirmed: settled && agent.status !== 'running', foregroundOnly: true }
      } finally { clearTimeout(timer) }
    }
    throw new Error('Unsupported SDK control operation')
  }

  const server = http.createServer(async (req, res) => {
    res.setHeader('Content-Type', 'application/json')
    try {
      const auth = Buffer.from(String(req.headers.authorization || ''))
      const wanted = Buffer.from('Bearer ' + secret)
      if (req.method !== 'POST' || req.url !== '/control' || auth.length !== wanted.length || !timingSafeEqual(auth, wanted)) { res.writeHead(403); res.end('{}'); return }
      const parts = []
      let size = 0
      for await (const part of req) { size += part.length; if (size > 65536) throw new Error('Request too large'); parts.push(part) }
      const payload = JSON.parse(Buffer.concat(parts).toString('utf8'))
      res.end(JSON.stringify({ result: await dispatch(payload.method, payload.args || {}) }))
    } catch (error) { res.writeHead(409); res.end(JSON.stringify({ error: String(error.message).slice(0, 200) })) }
  })
  await new Promise((resolve, reject) => { server.once('error', reject); server.listen(0, '127.0.0.1', resolve) })
  await fs.mkdir(config.root, { recursive: true })
  await fs.writeFile(endpoint, JSON.stringify({ port: server.address().port, pid: process.pid, contract: 1 }), { mode: 0o600 })
  ctx.effect(() => async () => {
    await new Promise(resolve => server.close(resolve))
    await fs.unlink(endpoint).catch(() => {})
  })
}
