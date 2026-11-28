/**
 * WIRE PROTOCOL MODULE (see SPEC.md): PORT_MITM_HOOK_SOURCE and the activate
 * expression returned by {@link portMitmActivateExpression} execute inside the
 * Desktop renderer; their text is protocol, not implementation.
 *
 * Desktop 26.1120 moved the request manager out of the renderer entirely: the
 * UI holds capnweb RPC stubs and drives every app-server interaction through
 * a MessageChannel session it opens via
 * `window.postMessage({type:"codex_desktop:connect-app-server-manager",
 * hostId, generation}, origin, [port])` (the preload forwards the port to the
 * main process, which pairs it with the real manager). This module intercepts
 * that handshake: it swaps the transferred port for its own relay pair, sits
 * between the UI and the main process, and
 *  - relays official frames verbatim (the official route must stay native),
 *  - diverts harness-routed frames (model `harnessmix/*`, `__harnessmixAccountId`
 *    markers, known external thread ids, `harnessmix/*` control methods) to the
 *    Host over the `__harnessmixSidecarSendV1` binding, resolving the client's
 *    pulled capnweb promise (`["resolve", id, value]`) with the Host response,
 *  - merges external threads into `thread/list` pages,
 *  - injects Host notifications by calling the UI's own subscription listener
 *    exports (`["push",["pipeline",-exportId,[],[{method,params}]]]`), using the
 *    subscription table recorded from the relayed `subscribe` calls,
 *  - routes UI `sendAppServerResponse` frames for Host server-requests back to
 *    the Host channel.
 *
 * Frame envelope (capnweb over MessagePort, verified live on 26.1120):
 *   client→server: ["push",["pipeline",promiseId,[...path],[...args]]],
 *                  ["pull",promiseId], ["release",promiseId,count]
 *   server→client: ["resolve",promiseId,value], ["reject",promiseId,error],
 *                  ["push",["pipeline",-exportId,[],[payload]]] (callbacks)
 * Promise ids are allocated sequentially per session starting at 1 (one per
 * client "push", in order), and `pull` names that same id.
 *
 * Two-phase install. The hook source is registered for every new document
 * (Page.addScriptToEvaluateOnNewDocument): it wraps the handshake, parks
 * handshakes for a short grace window and otherwise leaves the page stock —
 * on manager-ful builds (26.908) the owned-request-bridge keeps working and
 * the parked handshakes are released untouched. Activation happens only from
 * the install ladder's fallback (after manager discovery reports the request
 * manager unavailable), which flips the hook into MITM mode, drains parked
 * handshakes, installs the extension-facing policy object and dispatches the
 * policy-changed event. The manager-free synthetic sidecar transport remains
 * the final UI-only fallback if activation fails.
 */

export interface RendererPortMitmStatus {
  state: "ready";
  reason: "port-mitm-bridge";
  sessions: number;
  diverted: number;
  /** Set when the UI's boot session escaped pre-install; the caller should
   * reload the page so the self-activating hook owns the next handshake. */
  reloadNeeded?: boolean;
}

interface RendererEvaluate {
  evaluate<T = unknown>(expression: string): Promise<T>;
}

const PARK_GRACE_MS = 2_500;
const MERGE_WAIT_MS = 4_000;
const HOST_REQUEST_TIMEOUT_MS = 60_000;

export const PORT_MITM_HOOK_SOURCE = `(() => {
  if (window.__harnessmixPortMitmV1 != null) {
    return JSON.stringify({ state: 'hook-present', reason: 'port-mitm-bridge' });
  }
  const mitm = {
    active: false,
    sessions: [],
    externalThreadIds: new Set(),
    officialThreadIds: new Set(),
    selectedModel: null,
    selectedCodexAccountId: null,
    counts: { diverted: 0, relayed: 0, resolved: 0, injected: 0, merged: 0, parked: 0, released: 0, conversations: 0, serverFrames: 0, svcFrames: 0, pulls: 0 },
    failures: [],
    serverRequests: [],
    // Diagnostics: bounded operation log + per-operation counters, plus the
    // client-new-thread drafts diverted into the Host (26.1120 facade).
    opLog: [],
    opCounts: {},
    clientThreadIds: [],
    sentLog: [],
    replayLog: [],
  };
  window.__harnessmixPortMitmV1 = mitm;
  const isRecord = (value) => value != null && typeof value === 'object' && !Array.isArray(value);

  // ---- UI dispatch capture ----
  // Main reaches long-lived renderer services (bindSourceConversation,
  // setConversationPresented, registerOwner) over a direct channel the
  // preload established BEFORE this hook runs — those frames never cross the
  // intercepted sessions. Record the UI's message handlers per port (without
  // altering them) so a diverted startConversation can synthesize the
  // acceptance calls straight into the UI's dispatcher via MessageEvent.
  const uiHandlers = new Map();
  const uiServiceMethods = new Map();
  let dispatchPortsObserved = 0;
  // Ports whose handler was registered right before a manager handshake are
  // the UI ends of the intercepted sessions; every other captured port is a
  // candidate for the direct main->UI service channel (bindSourceConversation
  // and friends never cross the intercepted sessions).
  const sessionCandidatePorts = new Set();
  let lastHandlerPort = null;
  let lastHandlerAt = -1e9;
  const noteIncoming = (port, frame) => {
    if (!Array.isArray(frame) || frame[0] !== 'push' || !Array.isArray(frame[1]) || frame[1][0] !== 'pipeline') return;
    const id = frame[1][1];
    const path = frame[1][2];
    if (typeof id !== 'number' || id >= 0 || !Array.isArray(path) || path.length < 1 || typeof path[0] !== 'string' || path[0].length === 0) return;
    let perPort = uiServiceMethods.get(port);
    if (perPort == null) { perPort = new Map(); uiServiceMethods.set(port, perPort); }
    perPort.set(path[0], id);
  };
  const capturePortHandlers = () => {
    try {
      const proto = MessagePort.prototype;
      const omDesc = Object.getOwnPropertyDescriptor(proto, 'onmessage');
      if (omDesc != null && omDesc.set != null) {
        Object.defineProperty(proto, 'onmessage', {
          configurable: true,
          get: omDesc.get,
          set: function (handler) {
            try {
              if (typeof handler === 'function') {
                uiHandlers.set(this, { handler });
                dispatchPortsObserved += 1;
                mitm.dispatchPortsObserved = dispatchPortsObserved;
                lastHandlerPort = this;
                lastHandlerAt = Date.now();
              } else {
                uiHandlers.delete(this);
              }
            } catch {}
            return omDesc.set.call(this, handler);
          },
        });
      }
      const ae = proto.addEventListener;
      if (typeof ae === 'function') {
        proto.addEventListener = function (type, listener, options) {
          try {
            if (type === 'message' && typeof listener === 'function') {
              const existing = uiHandlers.get(this);
              if (existing == null) {
                uiHandlers.set(this, { listener });
                dispatchPortsObserved += 1;
                mitm.dispatchPortsObserved = dispatchPortsObserved;
              } else if (existing.listener == null) {
                existing.listener = listener;
              }
            }
          } catch {}
          return ae.call(this, type, listener, options);
        };
      }
    } catch {}
  };
  capturePortHandlers();
  // Deliver a main-style service call into every recorded UI dispatcher that
  // has observed named service traffic (the P1-style direct channel ports).
  const deliverMainServiceCall = (methodName, fallbackExportId, args) => {
    let delivered = 0;
    for (const [port, info] of uiHandlers) {
      if (sessionCandidatePorts.has(port)) continue;
      const perPort = uiServiceMethods.get(port);
      const id = (perPort != null ? perPort.get(methodName) : undefined) ?? fallbackExportId;
      const handler = typeof info.handler === 'function' ? info.handler : info.listener;
      if (typeof handler !== 'function') continue;
      try {
        handler.call(port, new MessageEvent('message', { data: ['push', ['pipeline', id, [methodName], args]] }));
        mitm.replayLog.push('ui ' + methodName);
        if (mitm.replayLog.length > 20) mitm.replayLog.shift();
        delivered += 1;
      } catch {}
    }
    return delivered;
  };
  const logOp = (operation, args) => {
    try {
      const first = Array.isArray(args) && args.length > 0 ? args[0] : null;
      const method = typeof first === 'string' ? first : null;
      const key = method == null ? operation : operation + '>' + method;
      mitm.opCounts[key] = (mitm.opCounts[key] ?? 0) + 1;
      mitm.opLog.push({ o: operation, m: method });
      if (mitm.opLog.length > 80) mitm.opLog.shift();
    } catch {}
  };
  const logPull = (importId) => {
    try {
      mitm.counts.pulls += 1;
      mitm.opLog.push({ o: 'pull', m: String(importId) });
      if (mitm.opLog.length > 80) mitm.opLog.shift();
    } catch {}
  };
  const logHandlerCall = (name, ok) => {
    try {
      const key = 'invoke>' + name + (ok ? '' : ':missing');
      mitm.opCounts[key] = (mitm.opCounts[key] ?? 0) + 1;
    } catch {}
  };
  // Deliver the awaited startConversation outcome to one party: the client
  // pull claim (["resolve", importId, outcome]) plus the onSettled handler.
  const deliverStartResolve = (record, party) => {
    const outcome = record.outcome;
    if (outcome == null || party.importId == null) return;
    try { party.session.appPort.postMessage(['resolve', party.importId, devaluateValue(outcome)]); logPull('resolve:' + party.importId); } catch {}
    party.importId = null;
  };
  const realPostMessage = window.postMessage.bind(window);
  const parkedHandshakes = [];
  window.__harnessmixPendingPortHandshakesV1 = parkedHandshakes;

  const flattenMethods = (value) => {
    if (typeof value === 'string') return [value];
    if (!Array.isArray(value)) return [];
    const flat = [];
    for (const entry of value) {
      if (typeof entry === 'string') flat.push(entry);
      else if (Array.isArray(entry)) for (const inner of entry) if (typeof inner === 'string') flat.push(inner);
    }
    return flat;
  };

  const rememberExternalThread = (thread) => {
    if (!isRecord(thread) || typeof thread.id !== 'string') return;
    if (thread.modelProvider === 'harnessmix' || thread.cliVersion === 'harnessmix') {
      mitm.externalThreadIds.add(thread.id);
      mitm.officialThreadIds.delete(thread.id);
    }
  };
  const rememberOfficialThread = (thread) => {
    if (!isRecord(thread) || typeof thread.id !== 'string') return;
    mitm.officialThreadIds.add(thread.id);
    mitm.externalThreadIds.delete(thread.id);
  };

  // ---- Host channel (sidecar binding -> page) ----
  const hostRequests = new Map();
  const controlRequests = new Map();
  const mergeWaits = new Map();
  // 26.1120 composer facade: clientThreadId ('client-new-thread:<uuid>') ->
  // divert record. Both port sessions (local + durable) mirror the same
  // startConversation call; the Host is invoked once and every party gets the
  // same callback invocations.
  const clientThreads = new Map();
  // clientThreadId -> divert record still awaiting its Host thread/start
  // response; mirrored sessions append themselves as parties while pending.
  const pendingConversations = new Map();
  // hostThreadId -> divert record while its first turn is in flight, so the
  // turn/completed notification can settle the composer (onSettled).
  const pendingTurns = new Map();
  let nextHostRequestOrdinal = 1;
  let nextControlOrdinal = 1;

  const requestHostAsync = (method, params, timeoutMs) =>
    new Promise((resolve, reject) => {
      if (typeof window.__harnessmixSidecarSendV1 !== 'function') {
        reject(new Error('Harness Mix sidecar binding is unavailable'));
        return;
      }
      const id = 'harnessmix/port-mitm/async/' + (nextControlOrdinal += 1);
      const entry = {
        resolve, reject,
        timer: setTimeout(() => {
          if (controlRequests.get(id) !== entry) return;
          controlRequests.delete(id);
          reject(new Error(method + ' timed out without a Host response'));
        }, timeoutMs),
      };
      controlRequests.set(id, entry);
      try { window.__harnessmixSidecarSendV1(JSON.stringify({ id, method, params: params ?? {} })); }
      catch (error) {
        clearTimeout(entry.timer);
        controlRequests.delete(id);
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });

  const resolveClient = (session, promiseId, value) => {
    try { session.appPort.postMessage(['resolve', promiseId, value]); mitm.counts.resolved += 1; } catch {}
  };
  const rejectClient = (session, promiseId, error) => {
    const detail = isRecord(error) && typeof error.message === 'string' ? error : { message: String(error) };
    try { session.appPort.postMessage(['reject', promiseId, detail]); } catch {}
  };
  const sendToHost = (frame) => {
    if (typeof window.__harnessmixSidecarSendV1 !== 'function') {
      throw new Error('Harness Mix sidecar binding is unavailable');
    }
    window.__harnessmixSidecarSendV1(JSON.stringify(frame));
  };
  const failAllHostRequests = (message) => {
    mitm.failures.push(String(message).slice(0, 300));
    if (mitm.failures.length > 20) mitm.failures.shift();
    for (const [id, entry] of [...hostRequests]) {
      clearTimeout(entry.timer);
      hostRequests.delete(id);
      if (entry.mergeKey != null) settleMerge(entry.mergeKey, null);
      else if (entry.session != null) rejectClient(entry.session, entry.promiseId, message);
    }
    for (const [id, control] of [...controlRequests]) {
      clearTimeout(control.timer);
      controlRequests.delete(id);
      control.reject(new Error(message));
    }
  };

  const requestHost = (session, promiseId, method, params, extra) => {
    const id = 'harnessmix/port-mitm/' + (nextHostRequestOrdinal += 1);
    const entry = {
      session, promiseId, method,
      ...(isRecord(extra) ? extra : {}),
      timer: setTimeout(() => {
        if (hostRequests.get(id) !== entry) return;
        hostRequests.delete(id);
        if (entry.kind != null) {
          // Synthetic (fire-and-forget facade divert): no client promise to
          // reject; surface the timeout in the failure ring instead.
          mitm.failures.push(String(method + ' timed out').slice(0, 300));
          if (mitm.failures.length > 20) mitm.failures.shift();
          return;
        }
        rejectClient(session, promiseId, { message: method + ' timed out without a Host response' });
      }, ${HOST_REQUEST_TIMEOUT_MS}),
    };
    hostRequests.set(id, entry);
    mitm.counts.diverted += 1;
    sendToHost({ id, method, params: params ?? {} });
  };

  const settleMerge = (key, externalPage) => {
    const wait = mergeWaits.get(key);
    if (wait == null) return;
    mergeWaits.delete(key);
    clearTimeout(wait.timer);
    const official = wait.official;
    if (!isRecord(official) || !Array.isArray(official.data)) {
      resolveClient(wait.session, wait.promiseId, official);
      return;
    }
    const byId = new Map();
    for (const thread of official.data) {
      if (isRecord(thread) && typeof thread.id === 'string') byId.set(thread.id, thread);
    }
    if (Array.isArray(externalPage)) {
      for (const thread of externalPage) {
        if (isRecord(thread) && typeof thread.id === 'string') byId.set(thread.id, thread);
      }
    }
    mitm.counts.merged += 1;
    resolveClient(wait.session, wait.promiseId, { ...official, data: [...byId.values()] });
  };

  const deliverExternalPage = (key) => {
    const wait = mergeWaits.get(key);
    if (wait == null || wait.externalPending === true) return;
    wait.externalPending = true;
    const id = 'harnessmix/port-mitm/merge/' + (nextHostRequestOrdinal += 1);
    const entry = {
      mergeKey: key,
      timer: setTimeout(() => {
        if (hostRequests.get(id) === entry) hostRequests.delete(id);
        settleMerge(key, null);
      }, ${MERGE_WAIT_MS}),
    };
    hostRequests.set(id, entry);
    try {
      sendToHost({ id, method: 'harnessmix/thread/list', params: wait.params ?? { archived: false } });
    } catch {
      hostRequests.delete(id);
      settleMerge(key, null);
    }
  };

  // Invoke an exported callback (['export', -N]) on the renderer side. This
  // mirrors the capnweb shape the main process uses for facade callbacks:
  // ['push', ['pipeline', -exportId, [], [payload]]].
  // capnweb wire form wraps every plain data array one level deeper
  // ([[elems]]); the receiving evaluator unwraps exactly that level and
  // mark-dispatches anything else. Hand-written payloads carry bare arrays
  // (empty arrays especially), which the evaluator would read as malformed
  // marks and throw "unknown special value" mid-submission.
  const devaluateValue = (value) => {
    if (Array.isArray(value)) return [value.map((item) => devaluateValue(item))];
    if (value != null && typeof value === 'object') {
      const out = {};
      for (const key of Object.keys(value)) out[key] = devaluateValue(value[key]);
      return out;
    }
    return value;
  };
  const invokeExport = (session, exportSpec, payload, name) => {
    if (session == null || !Array.isArray(exportSpec) || exportSpec[0] !== 'export' || typeof exportSpec[1] !== 'number') {
      if (typeof name === 'string') logHandlerCall(name, false);
      return;
    }
    if (!session.liveExports.has(exportSpec[1])) {
      // Released or never registered on this session: pushing at it would
      // throw inside the UI evaluator and abort the whole session.
      if (typeof name === 'string') logHandlerCall(name + ':stale', false);
      return;
    }
    if (typeof name === 'string') logHandlerCall(name, true);
    // The args array itself must NOT be wrapped (the pipeline evaluator adds
    // its own unwrap level); only each argument is devaluated, so inner data
    // arrays travel as [[elems]] exactly like native senders produce.
    try { session.appPort.postMessage(['push', ['pipeline', exportSpec[1], [], Array.isArray(payload) ? payload.map((item) => devaluateValue(item)) : [payload]]]); } catch {}
  };
  // Invoke a method on an exported renderer SERVICE object (learned via
  // handleServerFrame): ['push', ['pipeline', -exportId, [method], [args]]].
  const invokeService = (session, exportId, methodName, args) => {
    if (session == null || typeof exportId !== 'number' || exportId >= 0 || typeof methodName !== 'string') return;
    try {
      session.appPort.postMessage(['push', ['pipeline', exportId, [methodName], Array.isArray(args) ? args : [args]]]);
      mitm.replayLog.push(session.hostId + ' -' + (-exportId) + ' ' + methodName);
      if (mitm.replayLog.length > 20) mitm.replayLog.shift();
    } catch {}
  };
  const settleDivertedTurn = (hostThreadId, errorDetail) => {
    if (typeof hostThreadId !== 'string') return;
    const record = pendingTurns.get(hostThreadId);
    if (record == null) return;
    pendingTurns.delete(hostThreadId);
    record.settled = true;
    // The startConversation outcome travels once through onSettled, delivered
    // from the turn/start response ({status:'created',...}). A completed turn
    // only cleans up the pending record; only an outcome that never got
    // accepted settles here, as the failed shape the store understands.
    // Either way the awaited facade promise must be resolved for every party
    // that claimed its pull, or the submit orchestrator hangs forever.
    record.outcome = errorDetail != null
      ? { status: 'failed', conversationId: hostThreadId, firstTurn: { status: 'failed' }, message: errorDetail }
      : record.outcome;
    for (const party of record.parties) deliverStartResolve(record, party);
    if (errorDetail == null || record.acceptanceSettled) return;
    for (const party of record.parties) {
      invokeExport(party.session, party.handlers.onSettled, [record.outcome], 'onSettled');
    }
  };

  const injectNotification = (method, params) => {
    if (typeof method !== 'string') return;
    if (method === 'thread/started' && isRecord(params)) rememberExternalThread(params.thread);
    // The Host reports every terminal turn state as turn/completed; the
    // projected turn carries the owning threadId (no top-level threadId).
    if (method === 'turn/completed' && isRecord(params)) {
      const turn = isRecord(params.turn) ? params.turn : null;
      const tid = typeof params.threadId === 'string' ? params.threadId
        : turn != null && typeof turn.threadId === 'string' ? turn.threadId : null;
      const failed = turn != null && turn.status === 'failed';
      settleDivertedTurn(tid, failed ? 'turn failed' : null);
    }
    let injected = 0;
    for (const session of mitm.sessions) {
      if (session.hostId !== 'local') continue;
      for (const subscription of session.subscriptions) {
        if (subscription.type !== 'notification') continue;
        if (!session.liveExports.has(subscription.exportId)) continue;
        if (subscription.methods.length > 0 && !subscription.methods.includes(method)) continue;
        try {
          session.appPort.postMessage(['push', ['pipeline', subscription.exportId, [], [devaluateValue({ method, params: params ?? {} })]]]);
          injected += 1;
        } catch {}
      }
    }
    if (injected > 0) mitm.counts.injected += injected;
  };

  const handleHostFrame = (value) => {
    if (!isRecord(value)) return;
    if (typeof value.harnessmixSidecarFailure === 'string') {
      failAllHostRequests(value.harnessmixSidecarFailure);
      return;
    }
    if (typeof value.method === 'string' && value.id === undefined) {
      injectNotification(value.method, value.params);
      return;
    }
    if (typeof value.method === 'string' && value.id !== undefined) {
      // Server-request from the Host (permission prompts and similar). The UI
      // delivery channel on manager-less builds is wired separately; park the
      // frames so nothing is lost while that path is refined.
      mitm.serverRequests.push({ id: value.id, method: value.method, params: value.params });
      if (mitm.serverRequests.length > 50) mitm.serverRequests.shift();
      return;
    }
    if (value.id === undefined) return;
    const entry = hostRequests.get(value.id);
    if (entry == null) {
      // Extension control-plane request (model catalogs, harness diagnostics,
      // collaboration settings, the usage relay) riding its own id space.
      const control = controlRequests.get(value.id);
      if (control == null) return;
      clearTimeout(control.timer);
      controlRequests.delete(value.id);
      if ('error' in value) {
        const detail = value.error;
        control.reject(detail instanceof Error ? detail : new Error(String((isRecord(detail) && detail.message) || detail)));
      } else {
        control.resolve(value.result);
      }
      return;
    }
    hostRequests.delete(value.id);
    clearTimeout(entry.timer);
    if (entry.mergeKey != null) {
      settleMerge(entry.mergeKey, 'error' in value ? null : value.result);
      return;
    }
    // Synthetic fire-and-forget facades (26.1120 startConversation divert):
    // there is no client promise; the response drives callback invocations.
    if (entry.kind === 'start-conversation') {
      if ('error' in value) {
        const message = String((isRecord(value.error) && value.error.message) || value.error || 'thread creation failed');
        mitm.failures.push(('startConversation: ' + message).slice(0, 300));
        if (mitm.failures.length > 20) mitm.failures.shift();
        if (typeof entry.clientThreadId === 'string') pendingConversations.delete(entry.clientThreadId);
        entry.record.outcome = {
          status: 'failed', conversationId: entry.clientThreadId ?? '',
          firstTurn: { status: 'failed' }, message,
        };
        for (const party of entry.record.parties) {
          deliverStartResolve(entry.record, party);
          invokeExport(party.session, party.handlers.onSettled, [entry.record.outcome], 'onSettled');
        }
        return;
      }
      const thread = isRecord(value.result) ? value.result.thread : null;
      rememberExternalThread(thread);
      if (typeof entry.clientThreadId === 'string') pendingConversations.delete(entry.clientThreadId);
      if (isRecord(thread) && typeof thread.id === 'string') {
        const record = entry.record;
        record.hostThreadId = thread.id;
        if (typeof entry.clientThreadId === 'string') {
          clientThreads.set(entry.clientThreadId, thread.id);
          mitm.clientThreadIds.push(entry.clientThreadId);
          if (mitm.clientThreadIds.length > 60) mitm.clientThreadIds.shift();
        }
        const nowMs = Date.now();
        const cwd = typeof record.cwd === 'string' ? record.cwd : null;
        const title = typeof thread.title === 'string' ? thread.title : null;
        for (const party of record.parties) {
          // 26.1120 acceptance is driven entirely through the startConversation
          // handler exports. afterConversationCreated fires the store binding
          // (the UI's own reaction then calls bindSourceConversation,
          // setConversationPresented and registerOwner over its direct
          // channel); onFirstTurnReady feeds the conversation record. Never
          // replay synthesized service frames with learned export ids here:
          // their capnweb marks reference stale table entries and the UI's
          // evaluator throws mid-submission ("no such export ID"), which
          // aborts the orchestrator and fails the draft.
          invokeExport(party.session, party.handlers.afterConversationCreated, [thread.id], 'afterConversationCreated');
          invokeExport(party.session, party.handlers.onFirstTurnReady, [{
            conversationId: thread.id, forkedFromId: null, hostId: party.session.hostId,
            createdAt: nowMs, updatedAt: nowMs, recencyAt: nowMs, title, cwd,
            environments: cwd != null ? [[{ environmentId: 'local', cwd, runtimeWorkspaceRoots: [cwd] }]] : [],
            environmentSelectionEvidence: { source: 'live', updatedAt: nowMs },
            gitInfo: null, hasUnreadTurn: true,
          }], 'onFirstTurnReady');
        }
        if (record.input != null) {
          pendingTurns.set(thread.id, record);
          requestHost(record.parties[0]?.session ?? null, 0, 'turn/start', {
            threadId: thread.id,
            input: record.input,
            ...(typeof record.clientUserMessageId === 'string' ? { clientUserMessageId: record.clientUserMessageId } : {}),
          }, { kind: 'start-turn', paramsThreadId: thread.id });
        }
      }
      return;
    }
    if (entry.kind === 'start-turn') {
      if ('error' in value) {
        const message = String((isRecord(value.error) && value.error.message) || value.error || 'turn failed to start');
        mitm.failures.push(('startConversation turn: ' + message).slice(0, 300));
        if (mitm.failures.length > 20) mitm.failures.shift();
        settleDivertedTurn(entry.paramsThreadId, message);
        return;
      }
      // 26.1120 acceptance: the awaited startConversation outcome reaches the
      // store through the onSettled handler as {status, conversationId,
      // firstTurn} (native frame CALL -180 {status:'created', firstTurn:{
      // status:'accepted', turnId}}). The wrapper promise resolves as
      // outcome-unknown on its own and falls back to this value; without it
      // the submit orchestrator never progresses and the composer sticks at
      // "creating chat".
      const record = pendingTurns.get(entry.paramsThreadId);
      if (record != null) {
        record.acceptanceSettled = true;
        const turnId = isRecord(value.result) && isRecord(value.result.turn) && typeof value.result.turn.id === 'string'
          ? value.result.turn.id
          : 'turn-' + Date.now().toString(36);
        record.outcome = {
          status: 'created',
          conversationId: entry.paramsThreadId,
          firstTurn: { status: 'accepted', turnId },
        };
        for (const party of record.parties) {
          deliverStartResolve(record, party);
          invokeExport(party.session, party.handlers.onSettled, [record.outcome], 'onSettled');
        }
      }
      return;
    }
    if (entry.session == null) return;
    if ('error' in value) { rejectClient(entry.session, entry.promiseId, value.error); return; }
    if (entry.method === 'thread/start' || entry.method === 'thread/resume' || entry.method === 'thread/read') {
      rememberExternalThread(isRecord(value.result) ? value.result.thread : null);
    }
    resolveClient(entry.session, entry.promiseId, value.result);
  };
  window.__harnessmixSidecarReceiveV1 = (frameText) => {
    let frame = null;
    try { frame = JSON.parse(frameText); } catch { return; }
    handleHostFrame(frame);
  };
  // Extension control-plane transport (model catalogs, harness diagnostics,
  // collaboration settings, usage relay). Lives in the passive phase: it does
  // not depend on session interception, and the 26.908 owned bridge would
  // overwrite this property with its own anyway (same contract).
  if (window.__harnessmixSidecarRequestV1 == null) {
    try {
      Object.defineProperty(window, '__harnessmixSidecarRequestV1', {
        configurable: true,
        value: {
          hostId: 'local',
          send(method, params) {
            return new Promise((resolve, reject) => {
              if (typeof method !== 'string' || !method.startsWith('harnessmix/')) {
                reject(new Error('harnessmix sidecar control channel carries harnessmix/* requests only'));
                return;
              }
              const id = 'harnessmix/sidecar-control/' + (nextControlOrdinal += 1);
              const entry = {
                resolve, reject,
                timer: setTimeout(() => {
                  if (controlRequests.get(id) !== entry) return;
                  controlRequests.delete(id);
                  reject(new Error(method + ' timed out without a Host response'));
                }, 20000),
              };
              controlRequests.set(id, entry);
              try { sendToHost({ id, method, params: params ?? {} }); }
              catch (error) {
                clearTimeout(entry.timer);
                controlRequests.delete(id);
                reject(error instanceof Error ? error : new Error(String(error)));
              }
            });
          },
        },
      });
    } catch {}
  }
  const parkedFrames = window.__harnessmixPendingSidecarFramesV1;
  window.__harnessmixPendingSidecarFramesV1 = undefined;
  if (Array.isArray(parkedFrames)) {
    for (const frame of parkedFrames.splice(0)) {
      try { handleHostFrame(JSON.parse(String(frame))); } catch {}
    }
  }

  // ---- routing rules ----
  const threadIdFromParams = (params) => {
    if (!isRecord(params)) return null;
    const value = params.threadId ?? params.conversationId;
    return typeof value === 'string' ? value : null;
  };
  const isThreadScoped = (method) =>
    typeof method === 'string' && (method.startsWith('thread/') || method.startsWith('turn/') || method.startsWith('review/'));
  const carriesRoute = (params) => isRecord(params) &&
    ((typeof params.model === 'string' && params.model.startsWith('harnessmix/')) ||
      typeof params.__harnessmixAccountId === 'string');

  const handleClientFrame = (session, frame, promiseId) => {
    if (!Array.isArray(frame) || frame.length < 1) return frame;
    const kind = frame[0];
    if (kind === 'push' && Array.isArray(frame[1])) {
      const expression = frame[1];
      if (Array.isArray(expression) && expression[0] === 'pipeline') {
        const path = expression[2];
        const args = expression[3];
        if (Array.isArray(path) && Array.isArray(args)) {
          const operation = path[path.length - 1];
          const routeKey = session.hostId + ':' + promiseId;
          logOp(operation, args);
          if (operation === 'startConversation') {
            // 26.1120 composer facade: startConversation(options, handlers) is
            // a fire-and-forget pipeline on the root capability — the renderer
            // never sends thread/start or turn/start for a submission, so the
            // sendRequest rules below cannot see it. With a selected Harness
            // Mix carrier, divert: translate to Host thread/start + turn/start
            // and mimic the facade callbacks so the composer does not hang.
            const options = isRecord(args[0]) ? args[0] : {};
            const handlers = isRecord(args[1]) ? args[1] : {};
            const clientThreadId = typeof handlers.clientThreadId === 'string' ? handlers.clientThreadId : null;
            const messageThreadId = typeof options.messageThreadId === 'string' ? options.messageThreadId : null;
            const knownThreadId = messageThreadId != null
              ? (clientThreads.get(messageThreadId) ??
                (mitm.externalThreadIds.has(messageThreadId) ? messageThreadId : null))
              : (clientThreads.get(clientThreadId) ?? null);
            const pending = clientThreadId != null ? pendingConversations.get(clientThreadId) : null;
            // Emergency pause switch: survives webview reloads via
            // localStorage; while set, every submission stays on the
            // official route so a crash loop cannot re-divert.
            const carrierSelected = mitm.selectedModel !== null &&
              (() => { try { return window.localStorage.getItem('harnessmixDivertPaused') !== '1'; } catch { return true; } })();
            // Divert when: the same draft is already in flight (mirror), the
            // submission targets a thread we diverted (follow-up), or it is a
            // brand-new draft (no messageThreadId). Follow-ups naming a thread
            // we do not own (official threads) stay on the official route.
            const divertable = pending != null || knownThreadId != null ||
              (messageThreadId == null && clientThreadId != null);
            if (carrierSelected && divertable) {
              const party = { session, handlers, importId: null, expectedImportId: promiseId };
              // Register the fresh handler exports as live so our own
              // invocations pass the stale-export guard below.
              for (const value of Object.values(handlers)) {
                if (Array.isArray(value) && value[0] === 'export' && typeof value[1] === 'number') session.liveExports.add(value[1]);
              }
              if (pending != null) {
                // Mirror session: same clientThreadId already in flight.
                if (!pending.parties.some((existing) => existing.session === session)) pending.parties.push(party);
                session.pendingStartPull = pending;
                // Keep main's export table aligned: it never sees the stolen
                // push, so it must see a placeholder push instead or every
                // later pull resolves against a shifted table.
                return ['push', ['pipeline', 0, ['__harnessmixDivertedPlaceholder'], []]];
              }
              if (knownThreadId != null) {
                // Follow-up turn on an already diverted thread. Desktop nests
                // composer input as [[items]]; the Host's prepareInput wants a
                // flat item list.
                const record = {
                  parties: [party], handlers, hostThreadId: knownThreadId, settled: false,
                  outcome: null, acceptanceSettled: false,
                };
                pendingTurns.set(knownThreadId, record);
                session.pendingStartPull = record;
                requestHost(session, 0, 'turn/start', {
                  threadId: knownThreadId,
                  ...(Array.isArray(options.input) ? { input: options.input.flat(1) } : {}),
                  ...(typeof options.clientUserMessageId === 'string' ? { clientUserMessageId: options.clientUserMessageId } : {}),
                }, { kind: 'start-turn', paramsThreadId: knownThreadId });
                mitm.counts.conversations += 1;
                return ['push', ['pipeline', 0, ['__harnessmixDivertedPlaceholder'], []]];
                return null;
              }
              // Brand-new draft: create the Host thread, then chain its first
              // turn when thread/start responds (handleHostFrame).
              const record = {
                parties: [party], handlers, hostThreadId: null, settled: false,
                outcome: null, acceptanceSettled: false,
                cwd: typeof options.cwd === 'string' ? options.cwd : null,
                // Composer input arrives as [[items]]; flatten for the Host.
                input: Array.isArray(options.input) ? options.input.flat(1) : [],
                clientUserMessageId: typeof options.clientUserMessageId === 'string' ? options.clientUserMessageId : null,
              };
              pendingConversations.set(clientThreadId, record);
              session.pendingStartPull = record;
              if (pendingConversations.size > 40) {
                const oldest = pendingConversations.keys().next().value;
                pendingConversations.delete(oldest);
              }
              requestHost(session, 0, 'thread/start', {
                model: mitm.selectedModel,
                ...(record.cwd != null ? { cwd: record.cwd } : {}),
                ...(typeof mitm.selectedCodexAccountId === 'string' ? { __harnessmixAccountId: mitm.selectedCodexAccountId } : {}),
                ...(clientThreadId != null ? { clientThreadId } : {}),
                threadSource: 'user',
              }, { kind: 'start-conversation', record, clientThreadId });
              mitm.counts.conversations += 1;
              return ['push', ['pipeline', 0, ['__harnessmixDivertedPlaceholder'], []]];
            }
          }
          if (operation === 'subscribe' && isRecord(args[0])) {
            const spec = args[0];
            const listener = Array.isArray(spec.listener) && spec.listener[0] === 'export' ? spec.listener[1] : null;
            if (typeof listener === 'number') {
              session.liveExports.add(listener);
              session.subscriptions.push({
                exportId: listener,
                type: spec.type,
                methods: flattenMethods(spec.methods),
                hostId: isRecord(spec.key) ? spec.key.hostId : null,
              });
            }
          }
          if (operation === 'sendRequest' && typeof args[0] === 'string') {
            const method = args[0];
            const params = args[1];
            if (method === 'thread/list') {
              session.mergeCandidates.add(routeKey);
              session.mergeParams.set(routeKey, isRecord(params) ? params : { archived: false });
              mitm.counts.relayed += 1;
              return frame;
            }
            if (method.startsWith('harnessmix/')) {
              session.diverted.set(routeKey, { method, params });
              mitm.counts.diverted += 1;
              return null;
            }
            if (method === 'thread/start') {
              // Route the draft like the 26.908 bridge's routeThreadStart: a
              // selected carrier is sticky and rewrites every user-thread
              // start until the next account selection clears it; internal
              // background threads (title generation, extension hosts) stay
              // on the official route.
              const userThread = !isRecord(params) ||
                params.threadSource === undefined || params.threadSource === 'user';
              const routed = {
                ...(isRecord(params) ? params : {}),
                ...(mitm.selectedModel !== null ? { model: mitm.selectedModel } : {}),
                ...(mitm.selectedCodexAccountId !== null && userThread
                  ? { __harnessmixAccountId: mitm.selectedCodexAccountId }
                  : {}),
              };
              if (carriesRoute(routed) || (mitm.selectedModel !== null && userThread)) {
                session.diverted.set(routeKey, { method: 'thread/start', params: routed });
                mitm.counts.diverted += 1;
                return null;
              }
            }
            if (isThreadScoped(method) && !carriesRoute(params) && method !== 'thread/start') {
              const threadId = threadIdFromParams(params);
              const divert = threadId != null
                ? mitm.externalThreadIds.has(threadId)
                : mitm.selectedModel !== null;
              if (divert) {
                session.diverted.set(routeKey, { method, params });
                mitm.counts.diverted += 1;
                return null;
              }
            }
          }
          if (operation === 'prewarmThreadStart') {
            // Prewarms carrying a Harness Mix route stay ephemeral (switching
            // the selected Harness must not publish an empty sidebar thread);
            // the Host promotes an ephemeral external thread on first input.
            // Official prewarms keep Desktop's own flags untouched.
            const params = args[0];
            const userThread = !isRecord(params) ||
              params.threadSource === undefined || params.threadSource === 'user';
            const routed = {
              ...(isRecord(params) ? params : {}),
              ...(mitm.selectedModel !== null ? { model: mitm.selectedModel } : {}),
              ...(mitm.selectedCodexAccountId !== null && userThread
                ? { __harnessmixAccountId: mitm.selectedCodexAccountId }
                : {}),
            };
            const routedParams = carriesRoute(routed) && !(isRecord(routed) && routed.ephemeral === true)
              ? { ...routed, ephemeral: true }
              : routed;
            if (carriesRoute(routedParams)) {
              session.diverted.set(routeKey, { method: 'thread/start', params: routedParams });
              mitm.counts.diverted += 1;
              return null;
            }
          }
          if (operation === 'sendAppServerResponse' && isRecord(args[1]) &&
              typeof args[1].id === 'string' &&
              args[1].id.startsWith('harnessmix/remote-control-bridge/server-request/')) {
            try {
              sendToHost({ ...args[1], id: args[1].id.slice('harnessmix/remote-control-bridge/server-request/'.length) });
            } catch {}
            return null;
          }
        }
      }
      mitm.counts.relayed += 1;
      return frame;
    }
    if (kind === 'pull' && typeof frame[1] === 'number') {
      logPull(frame[1]);
      // Claim the await of a diverted startConversation. The client numbered
      // the stolen call's import by its push ordinal on this session
      // (promiseId), so a pull for that exact id is ours to answer; relaying
      // it would make main throw "no such export ID" and abort the submit.
      let claimedParty = null;
      let claimedRecord = null;
      const pools = [pendingConversations, pendingTurns];
      for (const pool of pools) {
        for (const record of pool.values()) {
          const party = record.parties.find((p) => p.session === session &&
            p.expectedImportId === frame[1] && p.importId == null);
          if (party != null) { claimedParty = party; claimedRecord = record; break; }
        }
        if (claimedParty != null) break;
      }
      if (claimedParty != null) {
        claimedParty.importId = frame[1];
        deliverStartResolve(claimedRecord, claimedParty);
        return null;
      }
      const routeKey = session.hostId + ':' + frame[1];
      const diverted = session.diverted.get(routeKey);
      if (diverted != null) {
        session.diverted.delete(routeKey);
        try { requestHost(session, frame[1], diverted.method, diverted.params); } catch (error) {
          rejectClient(session, frame[1], error);
        }
        return null;
      }
      if (session.mergeCandidates.has(routeKey)) {
        mergeWaits.set(routeKey, {
          session, promiseId: frame[1], official: undefined, externalPending: false,
          params: session.mergeParams.get(routeKey) ?? { archived: false },
          timer: setTimeout(() => settleMerge(routeKey, null), ${MERGE_WAIT_MS}),
        });
        deliverExternalPage(routeKey);
        return frame;
      }
      return frame;
    }
    return frame;
  };

  const handleServerFrame = (session, frame) => {
    if (!Array.isArray(frame) || frame.length < 2) return frame;
    mitm.counts.serverFrames += 1;
    // Learn renderer service exports from main->renderer method calls so the
    // startConversation divert can replay conversation-acceptance calls
    // (bindSourceConversation / setConversationPresented / registerOwner).
    if (frame[0] === 'push' && Array.isArray(frame[1]) && frame[1][0] === 'pipeline') {
      const id = frame[1][1];
      const path = frame[1][2];
      if (typeof id === 'number' && id < 0 && Array.isArray(path) && path.length >= 1 &&
          typeof path[0] === 'string' && path[0].length > 0) {
        mitm.counts.svcFrames += 1;
        try { session.serviceMethods.set(path[0], id); } catch {}
      }
    }
    if (frame[0] === 'release' && typeof frame[1] === 'number' && frame[1] < 0) {
      // Main releasing a renderer export: retire it so we never push a
      // pipeline at a dead export id (that throws inside the UI evaluator
      // and kills the session).
      session.liveExports.delete(frame[1]);
      for (let i = session.subscriptions.length - 1; i >= 0; i--) {
        if (session.subscriptions[i].exportId === frame[1]) session.subscriptions.splice(i, 1);
      }
    }
    if (frame[0] === 'resolve' && typeof frame[1] === 'number') {
      const routeKey = session.hostId + ':' + frame[1];
      if (session.mergeCandidates.has(routeKey) && mergeWaits.has(routeKey)) {
        const wait = mergeWaits.get(routeKey);
        wait.official = frame[2];
        deliverExternalPage(routeKey);
        return null; // held; settleMerge emits the merged resolve
      }
      // Every thread object the MAIN side resolves belongs to the official
      // route: external threads resolve through this bridge instead.
      if (isRecord(frame[2]) && isRecord(frame[2].thread)) rememberOfficialThread(frame[2].thread);
      return frame;
    }
    return frame;
  };

  const attachSession = (message, appPort, origin) => {
    const relay = new MessageChannel();
    const session = {
      hostId: isRecord(message) && typeof message.hostId === 'string' ? message.hostId : 'local',
      appPort,
      relay: relay.port1,
      pushCount: 0,
      subscriptions: [],
      diverted: new Map(),
      mergeCandidates: new Set(),
      mergeParams: new Map(),
      // Renderer service objects learned from relayed main->renderer calls
      // (methodName -> negative export id), used to replay the conversation
      // acceptance calls for diverted startConversation submits.
      serviceMethods: new Map(),
      // A diverted startConversation whose facade promise is still unclaimed:
      // the next client pull on this session is the await of that call, and
      // must be answered with ["resolve", importId, outcome] ourselves.
      pendingStartPull: null,
      // Renderer-side export ids (negative) this session is known to still
      // have live: handler exports captured at divert time and subscription
      // listeners. Main->UI "release" frames retire them; pushing a pipeline
      // at a retired export makes the UI evaluator throw and kills the whole
      // session (the webview then reloads and resubmits drafts in a loop).
      liveExports: new Set(),
      attachedAt: Date.now(),
    };
    mitm.sessions.push(session);
    if (mitm.sessions.length > 12) mitm.sessions.shift();
    appPort.onmessage = (event) => {
      const frame = event.data;
      const promiseId = session.pushCount + 1;
      const routed = handleClientFrame(session, frame, promiseId);
      if (Array.isArray(frame) && frame[0] === 'push') session.pushCount += 1;
      if (routed === null) return;
      try { session.relay.postMessage(routed); } catch {}
    };
    relay.port1.onmessage = (event) => {
      const routed = handleServerFrame(session, event.data);
      if (routed === null) return;
      try {
        mitm.sentLog.push(JSON.stringify(routed).slice(0, 600));
        if (mitm.sentLog.length > 60) mitm.sentLog.shift();
      } catch {}
      try { appPort.postMessage(routed); } catch {}
    };
    try { appPort.start?.(); relay.port1.start?.(); } catch {}
    try { realPostMessage(message, origin ?? '*', [relay.port2]); } catch {
      try { appPort.close?.(); } catch {}
      mitm.sessions = mitm.sessions.filter((entry) => entry !== session);
    }
  };

  // ---- window-level service frame learning + delivery ----
  // Main reaches long-lived renderer services over the ipc-delivered window
  // port: the preload decodes those frames and re-dispatches them as
  // window MessageEvents (source=window, origin=location.origin). The same
  // dispatch is the delivery path for the acceptance calls a diverted
  // startConversation must reproduce.
  const appHostLearned = {};
  const appHostLearnedIds = { clientThreadId: null, threadId: null };
  let windowSpyInstalled = false;
  const learnWindowFrame = (frame) => {
    if (!Array.isArray(frame) || frame[0] !== 'push' || !Array.isArray(frame[1]) || frame[1][0] !== 'pipeline') return;
    const path = frame[1][2];
    if (!Array.isArray(path) || path.length < 1 || typeof path[0] !== 'string') return;
    const name = path[0];
    if (name !== 'bindSourceConversation' && name !== 'setConversationPresented' && name !== 'registerOwner') return;
    appHostLearned[name] = JSON.parse(JSON.stringify(frame));
    if (name === 'bindSourceConversation') {
      const strings = [];
      (function collect(node) {
        if (typeof node === 'string') strings.push(node);
        else if (Array.isArray(node)) node.forEach(collect);
        else if (node != null && typeof node === 'object') Object.values(node).forEach(collect);
      })(frame);
      const cid = strings.find((x) => x.startsWith('client-new-thread:'));
      const tid = strings.find((x) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(x));
      if (cid != null) appHostLearnedIds.clientThreadId = cid;
      if (tid != null) appHostLearnedIds.threadId = tid;
    }
    mitm.appHostLearned = Object.keys(appHostLearned);
    mitm.appHostLearnedFrames = appHostLearned;
  };
  const installWindowSpy = () => {
    if (windowSpyInstalled) return;
    windowSpyInstalled = true;
    try {
      window.addEventListener('message', (event) => {
        try { learnWindowFrame(event.data); } catch {}
      });
    } catch {}
  };
  installWindowSpy();
  // ---- app-host channel (26.1120 direct main->UI service channel) ----
  // The renderer posts {type:'connect-app-host', port} through window msgs; the
  // preload forwards that port to main over ipc. Main reaches long-lived
  // renderer services (bindSourceConversation, setConversationPresented,
  // registerOwner) on this channel — never across the intercepted manager
  // sessions. Intercept it exactly like the manager handshake: hold the
  // main seat, relay to real main through a substituted pair, learn the
  // acceptance frames verbatim, and replay them (ids substituted) for
  // diverted startConversation submits.
  const appHostSeats = [];
  const deliverAppHostAcceptance = (methodName, substituteFrom, substituteTo, fallbackArgs) => {
    const learned = appHostLearned[methodName];
    let frame;
    if (learned != null) {
      frame = JSON.parse(JSON.stringify(learned));
      const walk = (node) => {
        if (typeof node === 'string') {
          if (appHostLearnedIds.clientThreadId != null && node === appHostLearnedIds.clientThreadId && substituteFrom != null) return substituteFrom;
          if (appHostLearnedIds.threadId != null && node === appHostLearnedIds.threadId && substituteTo != null) return substituteTo;
          return node;
        }
        if (Array.isArray(node)) { for (let i = 0; i < node.length; i++) node[i] = walk(node[i]); return node; }
        if (node != null && typeof node === 'object') { for (const k of Object.keys(node)) node[k] = walk(node[k]); return node; }
        return node;
      };
      frame = walk(frame);
    } else {
      frame = ['push', ['pipeline', methodName === 'registerOwner' ? -67 : methodName === 'setConversationPresented' ? -138 : -66, [methodName], fallbackArgs]];
    }
    try {
      // Mirror the preload's own main->UI delivery: window MessageEvent.
      window.dispatchEvent(new MessageEvent('message', { data: frame, origin: window.location.origin, source: window }));
      mitm.replayLog.push('win ' + methodName);
      if (mitm.replayLog.length > 20) mitm.replayLog.shift();
      return 1;
    } catch { return 0; }
  };
  const attachAppHost = (uiSeat, mainEnd) => {
    // uiSeat = the port the renderer handed over (main's seat on the wire);
    // mainEnd = my relay end toward the REAL main process.
    appHostSeats.push(uiSeat);
    if (appHostSeats.length > 4) appHostSeats.shift();
    uiSeat.onmessage = (event) => {
      try { mainEnd.postMessage(event.data, event.ports && event.ports.length > 0 ? [...event.ports] : undefined); } catch {}
    };
    mainEnd.onmessage = (event) => {
      try { learnAppHostFrame(event.data); } catch {}
      try { uiSeat.postMessage(event.data, event.ports && event.ports.length > 0 ? [...event.ports] : undefined); } catch {}
    };
    try { uiSeat.start?.(); mainEnd.start?.(); } catch {}
    mitm.appHostAttached = appHostSeats.length;
  };
  // Handshake interceptor: while the transport is not yet active (controller
  // still installing) park handshakes briefly; once active, MITM them.
  window.postMessage = function (message, origin, ports) {
    try {
      if (
        isRecord(message) && message.type === 'connect-app-host' &&
        Array.isArray(ports) && ports.length === 1 && ports[0] != null
      ) {
        const appSeat = ports[0];
        if (mitm.active === true) {
          try {
            const relay = new MessageChannel();
            const replacement = {};
            for (const key of Object.keys(message)) replacement[key] = message[key];
            replacement.port = relay.port2;
            attachAppHost(appSeat, relay.port1);
            realPostMessage(replacement, origin, [relay.port2]);
          } catch {
            try { realPostMessage(message, origin, ports); } catch {}
          }
          return;
        }
        parkedHandshakes.push({ message, origin, port: appSeat, kind: 'app-host' });
        mitm.counts.parked += 1;
        setTimeout(() => {
          const index = parkedHandshakes.findIndex((entry) => entry.port === appSeat);
          if (index >= 0 && mitm.active !== true) {
            parkedHandshakes.splice(index, 1);
            mitm.counts.released += 1;
            try { realPostMessage(message, origin, [appSeat]); } catch {}
          }
        }, ${PARK_GRACE_MS});
        return;
      }
      if (
        isRecord(message) && message.type === 'codex_desktop:connect-app-server-manager' &&
        Array.isArray(ports) && ports.length === 1
      ) {
        if (mitm.active === true) {
          try {
            if (lastHandlerPort != null && Date.now() - lastHandlerAt < 250) {
              sessionCandidatePorts.add(lastHandlerPort);
              lastHandlerPort = null;
            }
          } catch {}
          attachSession(message, ports[0], origin);
          return;
        }
        parkedHandshakes.push({ message, origin, port: ports[0] });
        mitm.counts.parked += 1;
        setTimeout(() => {
          const index = parkedHandshakes.findIndex((entry) => entry.port === ports[0]);
          if (index >= 0 && mitm.active !== true) {
            parkedHandshakes.splice(index, 1);
            mitm.counts.released += 1;
            try { realPostMessage(message, origin, [ports[0]]); } catch {}
          }
        }, ${PARK_GRACE_MS});
        return;
      }
    } catch {}
    return realPostMessage(message, origin, ports);
  };

  // Extension-facing policy object, installed at activation time.
  const installPolicy = () => {
    // The owned request target makes the extension's route resolver bind the
    // WINDOW policy into its route (instead of the carrier-free synthetic
    // route), so agent selection actually calls policy.select and the MITM
    // learns the carrier to steer port sessions with. Methods below carry
    // both harnessmix/* control calls and native app-server calls to the
    // Host, mirroring the 26.908 patched-bridge contract.
    const ownedTarget = Object.freeze({
      getHostId: () => 'local',
      sendRequest: (method, params) => requestHostAsync(method, params, 60000),
      requestClient: Object.freeze({
        hostId: 'local',
        sendRequest: (method, params) => requestHostAsync(method, params, 60000),
        prewarmThreadStart: (params) =>
          requestHostAsync('thread/start', {
            ...(isRecord(params) ? params : {}),
            ...(isRecord(params) &&
            ((typeof params.model === 'string' && params.model.startsWith('harnessmix/')) ||
              typeof params.__harnessmixAccountId === 'string')
              ? { ephemeral: true }
              : {}),
          }, 60000),
        enqueueRequest: (method, params, _options, dispatch) => {
          const requestId = 'harnessmix/port-mitm/enqueue/' + (nextControlOrdinal += 1);
          try { dispatch?.({ id: requestId, method, params: params ?? {} }); } catch {}
          return requestHostAsync(method, params, 60000);
        },
        onResult: () => {},
        onError: () => {},
      }),
    });
    const policy = Object.freeze({
      state: 'ready',
      hostId: 'local',
      owns() { return false; },
      requestTarget() { return ownedTarget; },
      select(model) {
        if (model !== null && (typeof model !== 'string' || !model.startsWith('harnessmix/'))) {
          throw new Error('Draft route Model must be a harnessmix transport carrier');
        }
        if (mitm.selectedModel === model) return false;
        mitm.selectedModel = model;
        return true;
      },
      selectAccount(accountId) {
        if (accountId !== null && !/^[A-Za-z0-9._~-]+$/u.test(accountId)) {
          throw new Error('Draft Codex Account ID must be filename-safe');
        }
        if (mitm.selectedCodexAccountId === accountId) return false;
        mitm.selectedCodexAccountId = accountId;
        return true;
      },
      clear() {
        mitm.selectedModel = null;
        mitm.selectedCodexAccountId = null;
        return Promise.resolve();
      },
      dispose() {
        mitm.active = false;
        try { sessionStorage.removeItem('harnessmix-port-mitm'); } catch {}
      },
    });
    try { Object.defineProperty(window, '__harnessmixDraftPrewarmPolicyV1', { configurable: true, value: policy }); } catch {}
    try { window.dispatchEvent(new CustomEvent('harnessmix:draft-prewarm-policy-changed')); } catch {}
  };

  const activateNow = () => {
    // Manager-ful builds (26.908) must keep the owned-request-bridge route:
    // when an owned bridge is already installed on this page, that route owns
    // the request path and the MITM must not steal its port sessions. (The
    // ladder only calls activation after manager discovery failed, so a
    // missing owned bridge here means the manager-less route is correct.)
    const exposed = window.__harnessmixRequestBridgeV1;
    if (exposed != null && typeof exposed === 'object' && typeof exposed.manager?.sendRequest === 'function') {
      return JSON.stringify({ state: 'owned-bridge-present', reason: 'owned-request-bridge owns this page' });
    }
    try { sessionStorage.setItem('harnessmix-port-mitm', '1'); } catch {}
    installPolicy();
    mitm.active = true;
    const parked = parkedHandshakes.splice(0, parkedHandshakes.length);
    for (const entry of parked) attachSession(entry.message, entry.port, entry.origin);
    // No session attached on a page the app has clearly been running on for a
    // while means the boot handshake escaped before the hook existed; the UI
    // keeps its session for the whole page lifetime, so ask the controller
    // for one reload — the fresh document self-activates below and owns the
    // handshake from the start.
    const reloadNeeded = mitm.sessions.length === 0 && performance.now() > 3000;
    if (reloadNeeded) window.__harnessmixPortMitmReloadNeededV1 = true;
    return JSON.stringify({
      state: 'ready', reason: 'port-mitm-bridge',
      sessions: mitm.sessions.length, diverted: mitm.counts.diverted,
      reloadNeeded,
    });
  };

  // Self-activation on reloaded documents: the install ladder set the
  // sessionStorage marker on the previous document, so every future document
  // owned by this tab activates before the app's first handshake.
  try {
    if (sessionStorage.getItem('harnessmix-port-mitm') === '1') activateNow();
  } catch {}

  window.__harnessmixPortMitmActivateV1 = () => {
    mitm.activateCalls = (mitm.activateCalls ?? 0) + 1;
    mitm.lastActivateAt = Date.now();
    if (mitm.active === true) {
      return JSON.stringify({
        state: 'ready', reason: 'port-mitm-bridge',
        sessions: mitm.sessions.length, diverted: mitm.counts.diverted,
      });
    }
    const result = activateNow();
    if (JSON.parse(result).state !== 'ready') mitm.lastDecline = result;
    return result;
  };
  return JSON.stringify({ state: 'hook-installed', reason: 'port-mitm-bridge' });
})()`;

export function portMitmActivateExpression(): string {
  return `(() => {
    if (typeof window.__harnessmixPortMitmActivateV1 !== 'function') {
      return JSON.stringify({ state: 'absent', reason: 'hook not installed' });
    }
    return window.__harnessmixPortMitmActivateV1();
  })()`;
}

const PORT_MITM_STATUS_EXPRESSION = `(() => {
  const mitm = window.__harnessmixPortMitmV1;
  if (mitm == null || typeof mitm !== 'object') return JSON.stringify({ state: 'absent' });
  return JSON.stringify({
    state: mitm.active === true ? 'ready' : 'inactive',
    reason: 'port-mitm-bridge',
    sessions: Array.isArray(mitm.sessions) ? mitm.sessions.length : 0,
    diverted: mitm.counts?.diverted ?? 0,
    relayed: mitm.counts?.relayed ?? 0,
    injected: mitm.counts?.injected ?? 0,
    merged: mitm.counts?.merged ?? 0,
    parked: mitm.counts?.parked ?? 0,
    failures: Array.isArray(mitm.failures) ? mitm.failures.slice(-3) : [],
    externalThreads: mitm.externalThreadIds ? mitm.externalThreadIds.size : 0,
    serverRequests: Array.isArray(mitm.serverRequests) ? mitm.serverRequests.length : 0,
  });
})()`;

/** Install the hook (no-op when already present), then activate the transport. */
export async function installRendererPortMitmBridge(
  renderer: RendererEvaluate,
): Promise<RendererPortMitmStatus> {
  await renderer.evaluate(PORT_MITM_HOOK_SOURCE);
  const activated = await renderer.evaluate<string>(portMitmActivateExpression());
  let parsed: unknown;
  try {
    parsed = JSON.parse(String(activated));
  } catch {
    throw new Error("Renderer port MITM bridge returned an invalid status");
  }
  const status = parsed as { state?: unknown; reason?: unknown; sessions?: unknown; diverted?: unknown };
  if (typeof parsed !== "object" || parsed === null || status.state !== "ready" || status.reason !== "port-mitm-bridge") {
    throw new Error(`Renderer port MITM bridge did not become ready: ${String(activated).slice(0, 120)}`);
  }
  let reloadNeeded = false;
  try {
    const flag = await renderer.evaluate<string>(
      `(() => { const needed = window.__harnessmixPortMitmReloadNeededV1 === true; delete window.__harnessmixPortMitmReloadNeededV1; return String(needed); })()`,
    );
    reloadNeeded = String(flag) === "true";
  } catch {}
  return {
    state: "ready",
    reason: "port-mitm-bridge",
    sessions: typeof status.sessions === "number" ? status.sessions : 0,
    diverted: typeof status.diverted === "number" ? status.diverted : 0,
    ...(reloadNeeded ? { reloadNeeded: true } : {}),
  };
}

export async function readRendererPortMitmStatus(
  renderer: RendererEvaluate,
): Promise<Record<string, unknown> | null> {
  const raw = await renderer.evaluate<string>(PORT_MITM_STATUS_EXPRESSION);
  try {
    return JSON.parse(String(raw)) as Record<string, unknown>;
  } catch {
    return null;
  }
}
