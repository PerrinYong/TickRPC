/**
 * Zero-dependency TickRPC outbound WebSocket agent for TypeScript / JS engines.
 * Compatible with standard WebSocket (browser/JSB), WeChat MiniGame (wx.connectSocket),
 * and Douyin MiniGame (tt.connectSocket).
 */

export const PROTOCOL_VERSION = "tickrpc/v1";

const ERR_PARSE_ERROR = -32700;
const ERR_INVALID_REQUEST = -32600;
const ERR_METHOD_NOT_FOUND = -32601;
const ERR_INVALID_PARAMS = -32602;
const ERR_OPERATION_FAILED = -32000;

export interface ObservedEvent {
  hook: string;
  count: number;
  kind: string;
  frames: number;
  message: string;
  extra: Record<string, unknown>;
}

export interface HelloPayload {
  protocol: string;
  engine: string;
  engine_version: string;
  platform: string;
  session_id: string;
  pid: number;
  ready: boolean;
  operations: string[];
  metadata: Record<string, unknown>;
}

export interface CallResultPayload {
  status: string;
  operation: string;
  started_mono_ms: number;
  completed_mono_ms: number;
  expected_input: string | null;
  observed_events: ObservedEvent[];
  return_data: Record<string, unknown>;
}

export interface TerminalScheduleAck {
  status: "TRIGGER_SCHEDULED";
  operation: string;
  pid: number;
  delay_ms: number;
  metadata: Record<string, unknown>;
}

export interface RpcContext {
  readonly operation: string;
  readonly args: Record<string, unknown>;
  readonly context: Record<string, unknown>;
  expectedInput: string | null;
  status: string;
  readonly returnData: Record<string, unknown>;
  readonly observedEvents: ObservedEvent[];
  recordObservedEvent(event: {
    hook: string;
    count?: number;
    kind?: string;
    frames?: number;
    message?: string;
    extra?: Record<string, unknown>;
  }): void;
}

export type OperationHandler = (ctx: RpcContext) => void | Record<string, unknown> | Promise<void | Record<string, unknown>>;

export interface TickRpcAgentOptions {
  engine?: string;
  engineVersion?: string;
  platform?: string;
  sessionId?: string;
  pid?: number;
  ready?: boolean;
  metadata?: Record<string, unknown>;
  ensureReady?: (config: Record<string, unknown>) => Record<string, unknown> | Promise<Record<string, unknown>>;
  onDiagnostic?: (message: string) => void;
}

interface MiniGameSocketTask {
  onOpen(cb: () => void): void;
  onMessage(cb: (res: { data: unknown }) => void): void;
  onClose(cb: () => void): void;
  onError(cb: (err?: unknown) => void): void;
  send(opts: { data: string }): void;
  close(): void;
}

interface MiniGameGlobal {
  connectSocket(opts: { url: string }): MiniGameSocketTask;
}

interface WebSocketMessageEventLike {
  readonly data?: unknown;
}

interface StandardWebSocketLike {
  binaryType?: string;
  onopen: (() => void) | null;
  onmessage: ((event: WebSocketMessageEventLike) => void) | null;
  onclose: (() => void) | null;
  onerror: ((err?: unknown) => void) | null;
  send(data: string): void;
  close(): void;
}

type WebSocketConstructorLike = new (url: string) => StandardWebSocketLike;

interface TextDecoderLike {
  decode(input?: Uint8Array): string;
}

type TextDecoderConstructorLike = new (label?: string) => TextDecoderLike;

type SetTimeoutLike = (callback: () => void, ms?: number) => unknown;

interface SocketAdapter {
  send(text: string): void;
  close(): void;
}

function getGlobalObject(): Record<string, unknown> {
  if (typeof globalThis !== "undefined") {
    return globalThis as unknown as Record<string, unknown>;
  }
  return {};
}

function scheduleDelay(callback: () => void, delayMs: number): void {
  const g = getGlobalObject();
  const timerFn = g.setTimeout as SetTimeoutLike | undefined;
  if (typeof timerFn === "function") {
    timerFn(callback, delayMs);
    return;
  }
  void Promise.resolve().then(callback);
}

function monotonicNowMs(): number {
  const g = getGlobalObject();
  const perf = g.performance as { now?: () => number } | undefined;
  if (perf && typeof perf.now === "function") {
    return perf.now();
  }
  return Date.now();
}

function toUint8Array(data: unknown): Uint8Array | null {
  if (data instanceof Uint8Array) {
    return data;
  }
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  if (
    data instanceof ArrayBuffer ||
    Object.prototype.toString.call(data) === "[object ArrayBuffer]"
  ) {
    return new Uint8Array(data as ArrayBuffer);
  }
  return null;
}

function decodeUtf8Fallback(bytes: Uint8Array): string {
  const out: string[] = [];
  let chunk: number[] = [];
  const len = bytes.length;
  let i = 0;

  while (i < len) {
    const b0 = bytes[i];
    let cp = 0xfffd;

    if (b0 < 0x80) {
      cp = b0;
      i += 1;
    } else if ((b0 & 0xe0) === 0xc0 && i + 1 < len) {
      const b1 = bytes[i + 1];
      if ((b1 & 0xc0) === 0x80) {
        const candidate = ((b0 & 0x1f) << 6) | (b1 & 0x3f);
        if (candidate >= 0x80) {
          cp = candidate;
          i += 2;
        } else {
          i += 1;
        }
      } else {
        i += 1;
      }
    } else if ((b0 & 0xf0) === 0xe0 && i + 2 < len) {
      const b1 = bytes[i + 1];
      const b2 = bytes[i + 2];
      if ((b1 & 0xc0) === 0x80 && (b2 & 0xc0) === 0x80) {
        const candidate = ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
        if (candidate >= 0x800 && (candidate < 0xd800 || candidate > 0xdfff)) {
          cp = candidate;
          i += 3;
        } else {
          i += 1;
        }
      } else {
        i += 1;
      }
    } else if ((b0 & 0xf8) === 0xf0 && i + 3 < len) {
      const b1 = bytes[i + 1];
      const b2 = bytes[i + 2];
      const b3 = bytes[i + 3];
      if ((b1 & 0xc0) === 0x80 && (b2 & 0xc0) === 0x80 && (b3 & 0xc0) === 0x80) {
        const candidate =
          ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
        if (candidate >= 0x10000 && candidate <= 0x10ffff) {
          cp = candidate;
          i += 4;
        } else {
          i += 1;
        }
      } else {
        i += 1;
      }
    } else {
      i += 1;
    }

    chunk.push(cp);
    if (chunk.length >= 2048) {
      out.push(String.fromCodePoint(...chunk));
      chunk = [];
    }
  }

  if (chunk.length > 0) {
    out.push(String.fromCodePoint(...chunk));
  }
  return out.join("");
}

export function decodeIncomingData(data: unknown): string | null {
  if (typeof data === "string") {
    return data;
  }
  const bytes = toUint8Array(data);
  if (!bytes) {
    return null;
  }
  const g = getGlobalObject();
  const DecoderCtor = g.TextDecoder as TextDecoderConstructorLike | undefined;
  if (typeof DecoderCtor === "function") {
    try {
      return new DecoderCtor("utf-8").decode(bytes);
    } catch {
      // Fall back to pure TypeScript UTF-8 decoder.
    }
  }
  return decodeUtf8Fallback(bytes);
}

function isValidJsonRpcId(value: unknown): value is string | number | null {
  return (
    value === null ||
    typeof value === "string" ||
    (typeof value === "number" && Number.isFinite(value))
  );
}

/** Transport-independent session. Hosts supply delivery, clock and scheduling. */
export abstract class TickRpcAgentBase {
  protected abstract sendText(text: string): void;
  public abstract close(): void;

  protected nowMs(): number { return monotonicNowMs(); }
  protected schedule(callback: () => void, delayMs: number): void {
    scheduleDelay(callback, delayMs);
  }

  private readonly handlers = new Map<string, OperationHandler>();
  private readonly engine: string;
  private readonly engineVersion: string;
  private readonly platform: string;
  private readonly sessionId: string;
  private readonly pid: number;
  private readonly metadata: Record<string, unknown>;
  private ensureReadyHandler?: TickRpcAgentOptions["ensureReady"];
  private readonly onDiagnostic?: (message: string) => void;

  private ready: boolean;
  private quiesceUntilMonoMs = 0;

  constructor(options: TickRpcAgentOptions = {}) {
    this.engine = options.engine ?? "typescript";
    this.engineVersion = options.engineVersion ?? "";
    this.platform = options.platform ?? "web";
    this.sessionId = options.sessionId ?? "";
    this.pid = options.pid ?? 0;
    this.ready = options.ready ?? true;
    this.metadata = { ...(options.metadata ?? {}) };
    this.ensureReadyHandler = options.ensureReady;
    this.onDiagnostic = options.onDiagnostic;
  }

  public get isQuiescing(): boolean {
    return this.nowMs() < this.quiesceUntilMonoMs;
  }

  public setReady(ready: boolean): void {
    this.ready = ready;
  }

  public setEnsureReadyHandler(handler?: TickRpcAgentOptions["ensureReady"]): void {
    this.ensureReadyHandler = handler;
  }

  public registerOperation(name: string, handler: OperationHandler): void {
    this.handlers.set(name, handler);
  }

  public buildHello(): HelloPayload {
    return {
      protocol: PROTOCOL_VERSION,
      engine: this.engine,
      engine_version: this.engineVersion,
      platform: this.platform,
      session_id: this.sessionId,
      pid: this.pid,
      ready: this.ready,
      operations: Array.from(this.handlers.keys()).sort(),
      metadata: { ...this.metadata },
    };
  }

  protected async handleRawMessage(rawText: string): Promise<void> {
    let rawParsed: unknown;
    try {
      rawParsed = JSON.parse(rawText);
    } catch (err) {
      this.sendError(
        null,
        ERR_PARSE_ERROR,
        `Parse error: ${this.errorMessage(err)}`,
        undefined,
        true
      );
      return;
    }
    if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
      this.sendError(
        null,
        ERR_INVALID_REQUEST,
        "JSON-RPC request must be a JSON object",
        undefined,
        true
      );
      return;
    }
    const parsed = rawParsed as Record<string, unknown>;
    const hasId = Object.prototype.hasOwnProperty.call(parsed, "id");
    if (hasId && !isValidJsonRpcId(parsed.id)) {
      this.sendError(null, ERR_INVALID_REQUEST, "Invalid JSON-RPC id", undefined, true);
      return;
    }
    const reqId: string | number | null = hasId ? (parsed.id as string | number | null) : null;
    if (typeof parsed.method !== "string" || parsed.method.length === 0) {
      this.sendError(
        reqId,
        ERR_INVALID_REQUEST,
        "Missing or invalid JSON-RPC 'method'",
        undefined,
        true
      );
      return;
    }
    const method = parsed.method;
    let params: Record<string, unknown> = {};
    if (
      Object.prototype.hasOwnProperty.call(parsed, "params") &&
      parsed.params !== null &&
      parsed.params !== undefined
    ) {
      if (typeof parsed.params !== "object" || Array.isArray(parsed.params)) {
        this.sendError(reqId, ERR_INVALID_PARAMS, "params must be a JSON object", undefined, hasId);
        return;
      }
      params = parsed.params as Record<string, unknown>;
    }

    if (method === "rpc.hello") {
      this.sendResult(reqId, this.buildHello(), hasId);
      return;
    }

    if (method === "rpc.ensure_ready") {
      try {
        const config = this.asRecord(params.config);
        if (this.ensureReadyHandler) {
          const rawResult = await Promise.resolve(this.ensureReadyHandler(config));
          const result: Record<string, unknown> =
            rawResult && typeof rawResult === "object" && !Array.isArray(rawResult)
              ? { ...rawResult }
              : {};
          if (typeof result.ready === "boolean") {
            this.ready = result.ready;
          } else if (!("ready" in result) || result.ready === undefined || result.ready === null) {
            this.ready = true;
            result.ready = true;
          } else {
            this.ready = Boolean(result.ready);
            result.ready = this.ready;
          }
          this.sendResult(reqId, result, hasId);
        } else {
          this.sendResult(
            reqId,
            {
              ready: this.ready,
              protocol: PROTOCOL_VERSION,
              session_id: this.sessionId,
              pid: this.pid,
            },
            hasId
          );
        }
      } catch (err) {
        this.sendError(reqId, ERR_OPERATION_FAILED, this.errorMessage(err), undefined, hasId);
      }
      return;
    }

    if (method === "rpc.quiesce") {
      const rawDuration =
        params.duration_ms !== undefined && params.duration_ms !== null
          ? Number(params.duration_ms)
          : 0;
      const durationMs = Number.isFinite(rawDuration) ? Math.max(0, rawDuration) : 0;
      const untilMonoMs = this.nowMs() + durationMs;
      if (untilMonoMs > this.quiesceUntilMonoMs) {
        this.quiesceUntilMonoMs = untilMonoMs;
      }
      this.sendResult(
        reqId,
        {
          status: "QUIESCED",
          duration_ms: durationMs,
          until_mono_ms: untilMonoMs,
        },
        hasId
      );
      return;
    }

    if (method === "rpc.call" || method === "rpc.schedule_terminal") {
      const opName = typeof params.operation === "string" ? params.operation : "";
      if (!opName) {
        this.sendError(
          reqId,
          ERR_INVALID_PARAMS,
          "Missing required parameter 'operation'",
          undefined,
          hasId
        );
        return;
      }
      const handler = this.handlers.get(opName);
      if (!handler) {
        this.sendError(reqId, ERR_METHOD_NOT_FOUND, `Unknown operation: ${opName}`, undefined, hasId);
        return;
      }
      const ctx = this.createContext(opName, this.asRecord(params.args), this.asRecord(params.context));
      if (method === "rpc.schedule_terminal") {
        const rawDelay =
          params.delay_ms !== undefined && params.delay_ms !== null
            ? Number(params.delay_ms)
            : 20;
        const delayMs = Number.isFinite(rawDelay) ? Math.max(0, rawDelay) : 20;
        const ack: TerminalScheduleAck = {
          status: "TRIGGER_SCHEDULED",
          operation: opName,
          pid: this.pid,
          delay_ms: delayMs,
          metadata: { session_id: this.sessionId },
        };
        // Phase 1: send pre-confirmation before scheduling destructive execution.
        this.sendResult(reqId, ack, hasId);

        this.schedule(() => {
          Promise.resolve()
            .then(() => handler(ctx))
            .catch((err) => {
              this.emitDiagnostic(`Terminal operation error: ${this.errorMessage(err)}`);
            })
            .finally(() => {
              this.close();
            });
        }, delayMs);
        return;
      }

      const startedMonoMs = this.nowMs();
      try {
        const ret = await Promise.resolve(handler(ctx));
        if (ret && typeof ret === "object") {
          Object.assign(ctx.returnData, ret);
        }
        const completedMonoMs = this.nowMs();
        const payload: CallResultPayload = {
          status: ctx.status,
          operation: opName,
          started_mono_ms: startedMonoMs,
          completed_mono_ms: completedMonoMs,
          expected_input: ctx.expectedInput,
          observed_events: ctx.observedEvents,
          return_data: ctx.returnData,
        };
        this.sendResult(reqId, payload, hasId);
      } catch (err) {
        this.sendError(
          reqId,
          ERR_OPERATION_FAILED,
          this.errorMessage(err),
          { operation: opName },
          hasId
        );
      }
      return;
    }

    this.sendError(reqId, ERR_METHOD_NOT_FOUND, `Unknown RPC method: ${method}`, undefined, hasId);
  }

  private createContext(
    operation: string,
    args: Record<string, unknown>,
    context: Record<string, unknown>
  ): RpcContext {
    const observedEvents: ObservedEvent[] = [];
    const returnData: Record<string, unknown> = {};
    return {
      operation,
      args,
      context,
      expectedInput: null,
      status: "COMPLETED",
      returnData,
      observedEvents,
      recordObservedEvent(event) {
        observedEvents.push({
          hook: event.hook,
          count: event.count ?? 1,
          kind: event.kind ?? "",
          frames: event.frames ?? 0,
          message: event.message ?? "",
          extra: { ...(event.extra ?? {}) },
        });
      },
    };
  }

  private sendResult(id: string | number | null, result: unknown, shouldSend = true): void {
    if (!shouldSend) {
      return;
    }
    this.sendJson({
      jsonrpc: "2.0",
      id,
      result,
    });
  }

  private sendError(
    id: string | number | null,
    code: number,
    message: string,
    data?: Record<string, unknown>,
    shouldSend = true
  ): void {
    if (!shouldSend) {
      return;
    }
    const errObj: Record<string, unknown> = { code, message };
    if (data !== undefined) {
      errObj.data = data;
    }
    this.sendJson({
      jsonrpc: "2.0",
      id,
      error: errObj,
    });
  }

  protected sendJson(payload: Record<string, unknown>): void {
    try {
      this.sendText(JSON.stringify(payload));
    } catch {
      // Ignore send errors on closed socket.
    }
  }

  private asRecord(value: unknown): Record<string, unknown> {
    if (value && typeof value === "object" && !Array.isArray(value)) {
      return { ...(value as Record<string, unknown>) };
    }
    return {};
  }

  private errorMessage(err: unknown): string {
    if (err instanceof Error) {
      return err.message;
    }
    return String(err);
  }

  protected emitDiagnostic(message: string): void {
    if (this.onDiagnostic) {
      this.onDiagnostic(message);
    }
  }
}

/** Standard WebSocket and mini-game transport, with immediate dispatch by default. */
export class TickRpcAgent extends TickRpcAgentBase {
  private socket: SocketAdapter | null = null;
  private connected = false;

  protected sendText(text: string): void {
    if (this.connected) this.socket?.send(text);
  }

  protected dispatchMessage(callback: () => void): void { callback(); }

  public get isConnected(): boolean {
    return this.connected;
  }

  public connect(wsUrl: string): void {
    this.close();
    const g = getGlobalObject();

    const bindHandlers = (
      currentSocket: SocketAdapter,
      attach: (
        onOpen: () => void,
        onMessage: (rawData: unknown) => void,
        onClose: () => void
      ) => void
    ): void => {
      this.socket = currentSocket;
      const handleOpen = (): void => {
        if (this.socket !== currentSocket) {
          return;
        }
        this.connected = true;
        this.sendJson({
          jsonrpc: "2.0",
          method: "rpc.hello",
          params: this.buildHello(),
        });
      };

      const handleMessage = (rawData: unknown): void => {
        if (this.socket !== currentSocket) {
          return;
        }
        const text = decodeIncomingData(rawData);
        if (text !== null) {
          this.dispatchMessage(() => {
            if (this.socket === currentSocket) void this.handleRawMessage(text);
          });
        }
      };

      const handleClose = (): void => {
        if (this.socket !== currentSocket) {
          return;
        }
        this.connected = false;
        this.socket = null;
      };

      attach(handleOpen, handleMessage, handleClose);
    };

    const miniGame = [g.wx, g.tt].find(api =>
      typeof (api as MiniGameGlobal | undefined)?.connectSocket === "function"
    ) as MiniGameGlobal | undefined;
    if (miniGame) {
      const task = miniGame.connectSocket({ url: wsUrl });
      bindHandlers(
        {
          send: (text: string) => task.send({ data: text }),
          close: () => task.close(),
        },
        (handleOpen, handleMessage, handleClose) => {
          task.onOpen(handleOpen);
          task.onMessage((res) => handleMessage(res.data));
          task.onClose(handleClose);
          task.onError(() => handleClose());
        }
      );
      return;
    }

    const WsCtor = g.WebSocket as WebSocketConstructorLike | undefined;
    if (typeof WsCtor === "function") {
      const ws = new WsCtor(wsUrl);
      try {
        ws.binaryType = "arraybuffer";
      } catch {
        // Ignore read-only binaryType on custom WebSocket shims.
      }
      bindHandlers(
        {
          send: (text: string) => ws.send(text),
          close: () => ws.close(),
        },
        (handleOpen, handleMessage, handleClose) => {
          ws.onopen = handleOpen;
          ws.onmessage = (evt: WebSocketMessageEventLike) => handleMessage(evt.data);
          ws.onclose = handleClose;
          ws.onerror = () => handleClose();
        }
      );
      return;
    }

    this.emitDiagnostic("No compatible WebSocket client API available in this runtime.");
  }

  public close(): void {
    const sock = this.socket;
    this.socket = null;
    this.connected = false;
    if (sock) {
      try {
        sock.close();
      } catch {
        // Ignore teardown failures.
      }
    }
  }

}

/** Engine adapters queue inbound work on the next frame. */
export abstract class FrameTickRpcAgent extends TickRpcAgent {
  protected override dispatchMessage(callback: () => void): void {
    this.schedule(callback, 0);
  }

  protected abstract override schedule(callback: () => void, delayMs: number): void;
}

export interface CocosScheduler {
  scheduleOnce(callback: () => void, delaySeconds: number): void;
}

export class CocosTickRpcAgent extends FrameTickRpcAgent {
  constructor(private readonly component: CocosScheduler, options: TickRpcAgentOptions = {}) {
    super({ engine: "cocos", ...options });
  }

  protected override schedule(callback: () => void, delayMs: number): void {
    this.component.scheduleOnce(callback, delayMs / 1000);
  }
}

export interface LayaScheduler {
  frameOnce(frames: number, caller: object, callback: () => void): void;
  once(delayMs: number, caller: object, callback: () => void): void;
}

export class LayaTickRpcAgent extends FrameTickRpcAgent {
  constructor(private readonly timer: LayaScheduler, options: TickRpcAgentOptions = {}) {
    super({ engine: "laya", ...options });
  }

  protected override schedule(callback: () => void, delayMs: number): void {
    if (delayMs > 0) this.timer.once(delayMs, this, callback);
    else this.timer.frameOnce(1, this, callback);
  }
}
