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
 *  - relays every frame verbatim in both directions (the official route must
 *    stay native, and swallowing a client frame desyncs the capnweb tables:
 *    the UI only sends its `pull` when it awaits the promise, while
 *    intervening stream/pipe frames allocate and trailing-delete import ids —
 *    a diverted claim then misses, the dangling pull throws "no such export
 *    ID", the session aborts and the UI reload-loops. Proven live: pure
 *    client-direction passthrough froze the loop instantly),
 *  - substitutes the selected Harness Mix carrier into a brand-new draft's
 *    `collaborationMode.settings.model` — a pure value rewrite inside the
 *    startConversation payload. The frame keeps its exact structure, so the
 *    capnweb tables on both sides stay aligned (the 0e7a4e5 divert stole the
 *    push and desynced them under real traffic); main's request manager then
 *    natively sends thread/start over the stdio leg, where the shim routes
 *    the carrier to the Host and drives the whole acceptance chain itself.
 *  - records the UI's `subscribe` tables and live exports so Host
 *    notifications can be injected by calling the UI's own subscription
 *    listener exports (`["push",["pipeline",-exportId,[],[{method,params}]]]`).
 *
 * Everything else moved out of the frame path by design: `harnessmix/*`
 * control calls ride the `__harnessmixSidecarRequestV1` sidecar channel
 * (the extension model client routes them there directly), thread-scoped
 * calls on external threads are answered natively by the Host's stdio leg
 * (it IS the app-server under the shim bridge), and external threads are
 * merged into `thread/list` pages by the Host itself.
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
  /** Legacy divert counter — always 0 since the swallow machinery was removed
   * (frames relay verbatim; see the module header). Kept for status compat. */
  diverted: number;
  /** Set when the UI's boot session escaped pre-install; the caller should
   * reload the page so the self-activating hook owns the next handshake. */
  reloadNeeded?: boolean;
}

interface RendererEvaluate {
  evaluate<T = unknown>(expression: string): Promise<T>;
}

const PARK_GRACE_MS = 2_500;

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
    counts: { diverted: 0, substituted: 0, relayed: 0, resolved: 0, injected: 0, merged: 0, parked: 0, released: 0, conversations: 0, serverFrames: 0, svcFrames: 0, pulls: 0 },
    failures: [],
    serverRequests: [],
    // Diagnostics: bounded operation log + per-operation counters.
    opLog: [],
    opCounts: {},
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
  // altering them); diagnostics for the direct-channel traffic.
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
  const controlRequests = new Map();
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

  const sendToHost = (frame) => {
    if (typeof window.__harnessmixSidecarSendV1 !== 'function') {
      throw new Error('Harness Mix sidecar binding is unavailable');
    }
    window.__harnessmixSidecarSendV1(JSON.stringify(frame));
  };
  const failAllHostRequests = (message) => {
    mitm.failures.push(String(message).slice(0, 300));
    if (mitm.failures.length > 20) mitm.failures.shift();
    for (const [id, control] of [...controlRequests]) {
      clearTimeout(control.timer);
      controlRequests.delete(id);
      control.reject(new Error(message));
    }
  };

  const devaluateValue = (value) => {
    if (Array.isArray(value)) return [value.map((item) => devaluateValue(item))];
    if (value != null && typeof value === 'object') {
      const out = {};
      for (const key of Object.keys(value)) out[key] = devaluateValue(value[key]);
      return out;
    }
    return value;
  };

  const injectNotification = (method, params) => {
    if (typeof method !== 'string') return;
    if (method === 'thread/started' && isRecord(params)) rememberExternalThread(params.thread);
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
  // No frame-routing rules remain: every frame relays verbatim in both
  // directions. The only rewrites are the pure value substitutions below.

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
          logOp(operation, args);
          if (operation === 'startConversation') {
            // 26.1120 composer facade: startConversation(options, handlers) is
            // a fire-and-forget pipeline on the root capability. The 0e7a4e5
            // divert stole this push and mimicked the acceptance callbacks —
            // that desyncs the capnweb import/export tables on both sides
            // (import ids are non-monotonic: stream frames allocate and
            // trailing-delete, so a stolen push shifts every later id and
            // both readLoops die with "no such export ID" under real traffic).
            // Instead, rewrite VALUES only: with a selected Harness Mix
            // carrier and a brand-new draft, point
            // collaborationMode.settings.model at the carrier. The frame
            // keeps its exact structure, both tables stay aligned, main's
            // request manager copies settings.model straight into the stdio
            // thread/start (verified in app-server-host.js: model is taken
            // as i?.settings.model ?? null), the shim routes that carrier to
            // the Host, and the manager itself drives the native acceptance
            // chain (afterConversationCreated / onFirstTurnReady / onSettled).
            const options = isRecord(args[0]) ? args[0] : null;
            const handlers = isRecord(args[1]) ? args[1] : null;
            const clientThreadId = handlers != null && typeof handlers.clientThreadId === 'string' ? handlers.clientThreadId : null;
            const messageThreadId = options != null && typeof options.messageThreadId === 'string' ? options.messageThreadId : null;
            // Emergency pause switch: survives webview reloads via
            // localStorage; while set, every submission stays on the
            // official route.
            const paused = (() => { try { return window.localStorage.getItem('harnessmixDivertPaused') === '1'; } catch { return false; } })();
            const settings = options != null && isRecord(options.collaborationMode) && isRecord(options.collaborationMode.settings)
              ? options.collaborationMode.settings
              : null;
            if (!paused && mitm.selectedModel !== null && settings != null &&
                typeof settings.model === 'string' && messageThreadId == null && clientThreadId != null) {
              settings.model = mitm.selectedModel;
              mitm.counts.substituted += 1;
              logOp('substitute', [mitm.selectedModel]);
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
            // Nothing is diverted here — deliberately. Swallowing a session
            // frame (returning null and claiming its pull ordinal) desyncs the
            // capnweb import tables under real traffic and aborts the session.
            // harnessmix/* control methods are routed to the sidecar channel
            // by the extension model client itself; thread-scoped calls on
            // external threads are answered natively by the Host's stdio leg
            // (the Host IS the app-server under the shim bridge); external
            // threads are merged into thread/list pages by the Host. The
            // request below relays verbatim in every case.
          }
          // (operation === 'prewarmThreadStart' needs no handling: 26.1120
          // never prewarms from the renderer, and if a future build does, the
          // frame relays verbatim and the Host's stdio leg handles the start
          // natively. No swallowing.)
        }
      }
      mitm.counts.relayed += 1;
      return frame;
    }
    if (kind === 'pull' && typeof frame[1] === 'number') {
      // Every pushed promise relays verbatim, so every pull names an id the
      // main-side manager actually holds — no claims to check, nothing to
      // swallow (the claim miss was the reload-loop root cause).
      logPull(frame[1]);
      return frame;
    }
    return frame;
  };

  const handleServerFrame = (session, frame) => {
    if (!Array.isArray(frame) || frame.length < 2) return frame;
    mitm.counts.serverFrames += 1;
    // Learn renderer service exports from main->renderer method calls
    // (methodName -> export id); diagnostics for the direct-channel traffic.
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
    if (frame[0] === 'resolve' && typeof frame[1] === 'number' &&
        isRecord(frame[2]) && isRecord(frame[2].thread)) {
      // Every thread object the MAIN side resolves belongs to the official
      // route: external threads resolve natively through the Host's stdio
      // leg (the Host IS the app-server under the shim bridge).
      rememberOfficialThread(frame[2].thread);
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
      // Renderer service objects learned from relayed main->renderer calls
      // (methodName -> negative export id), diagnostics only.
      serviceMethods: new Map(),
      // Renderer-side export ids (negative) this session is known to still
      // have live: subscription listeners observed on the relay. Main->UI
      // "release" frames retire them; pushing a pipeline at a retired export
      // makes the UI evaluator throw and kills the whole session.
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
  // window MessageEvents (source=window, origin=location.origin). Learning
  // keeps the diagnostics (app-host relay + thread ids) current.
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
  // sessions. Relay it verbatim (a substituted relay pair keeps the seats
  // straight) and keep a passive copy of the frames for diagnostics.
  const appHostSeats = [];
  const attachAppHost = (uiSeat, mainEnd) => {
    // uiSeat = the port the renderer handed over (main's seat on the wire);
    // mainEnd = my relay end toward the REAL main process.
    appHostSeats.push(uiSeat);
    if (appHostSeats.length > 4) appHostSeats.shift();
    uiSeat.onmessage = (event) => {
      try { mainEnd.postMessage(event.data, event.ports && event.ports.length > 0 ? [...event.ports] : undefined); } catch {}
    };
    mainEnd.onmessage = (event) => {
      try {
        mitm.sentLog.push(JSON.stringify(event.data).slice(0, 600));
        if (mitm.sentLog.length > 60) mitm.sentLog.shift();
      } catch {}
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
    substituted: mitm.counts?.substituted ?? 0,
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
