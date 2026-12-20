export type SurfaceABI = "fari.html/1" | "fari.html/2" | "fari.html/3";
export type SurfaceProfile = "dashboard-v1" | "surface-v3";
export type EffectPolicy = "once" | "latest";
export type HostErrorPhase =
  | "mount"
  | "read"
  | "render"
  | "slot"
  | "route"
  | "intent"
  | "commit"
  | "effect"
  | "state";

export type NodeKind =
  | "group"
  | "progress"
  | "button"
  | "image"
  | "text"
  | "landmark"
  | "heading"
  | "pre"
  | "code"
  | "status"
  | "disclosure"
  | "link"
  | "form"
  | "label"
  | "input"
  | "select"
  | "checkbox"
  | "table"
  | "thead"
  | "tbody"
  | "tr"
  | "th"
  | "td"
  | "dialog"
  | "svg"
  | "svg_rect"
  | "svg_circle"
  | "svg_line"
  | "svg_path"
  | "svg_text"
  | "svg_g"
  | "slot";

export interface SelectOptionItem {
  readonly value?: string;
  readonly key?: string;
  readonly label?: string;
  readonly text?: string;
  readonly disabled?: boolean;
}

export interface InputEventSlots {
  readonly input?: number;
  readonly change?: number;
  readonly submit?: number;
}

export interface SurfaceNode {
  readonly kind: NodeKind;
  readonly key: string;
  readonly classes?: readonly string[];
  readonly label?: string;
  readonly title?: string;
  readonly text?: string;
  readonly value?: unknown;
  readonly max?: number | string;
  readonly min?: number | string;
  readonly step?: number;
  readonly pressed?: boolean;
  readonly expanded?: boolean;
  readonly disabled?: boolean;
  readonly role?: string;
  readonly level?: number;
  readonly live?: "polite" | "assertive";
  readonly atomic?: boolean;
  readonly open?: boolean;
  readonly modal?: boolean;
  readonly summary?: string;
  readonly route?: string;
  readonly params?: unknown;
  readonly current?: boolean;
  readonly external?: boolean;
  readonly forKey?: string;
  readonly for_key?: string;
  readonly inputKind?: "search" | "text" | "date" | "range";
  readonly type?: string;
  readonly placeholder?: string;
  readonly options?: readonly (SelectOptionItem | string)[];
  readonly checked?: boolean;
  readonly scope?: "col" | "row";
  readonly sort?: "none" | "ascending" | "descending";
  readonly colspan?: number;
  readonly width?: number | string;
  readonly height?: number | string;
  readonly viewBox?: string;
  readonly preserveAspectRatio?: string;
  readonly hidden?: boolean;
  readonly x?: number | string;
  readonly y?: number | string;
  readonly cx?: number | string;
  readonly cy?: number | string;
  readonly r?: number | string;
  readonly x1?: number | string;
  readonly y1?: number | string;
  readonly x2?: number | string;
  readonly y2?: number | string;
  readonly rx?: number | string;
  readonly ry?: number | string;
  readonly d?: string;
  readonly fill?: string;
  readonly stroke?: string;
  readonly strokeWidth?: number | string;
  readonly strokeLinecap?: string;
  readonly strokeLinejoin?: string;
  readonly opacity?: number | string;
  readonly transform?: string;
  readonly textAnchor?: string;
  readonly fontSize?: number | string;
  readonly slotName?: string;
  readonly slotParam?: string;
  readonly name?: string;
  readonly param?: string;
  readonly id?: string;
  readonly bindingSlot?: number;
  readonly eventSlots?: InputEventSlots;
  readonly bindingSlots?: Readonly<Record<string, number>> | readonly number[];
  readonly bindings?: Readonly<Record<string, number>> | readonly number[];
  readonly attrs?: Readonly<Record<string, unknown>>;
  readonly children?: readonly SurfaceNode[];
}

export type BindingEventKind = "activate" | "input" | "change" | "submit" | "dismiss";

export interface SurfaceBinding<I = unknown> {
  readonly slot: number;
  readonly key: string;
  readonly event?: BindingEventKind;
  readonly valueField?: string;
  readonly intent: I;
}

export interface SurfaceFrame<I = unknown> {
  readonly nodes: readonly SurfaceNode[];
  readonly bindings: readonly SurfaceBinding<I>[];
  bindingFor(slot: number): SurfaceBinding<I> | undefined;
}

export interface SurfaceMachine<S = unknown, I = unknown> {
  initial(): S;
  update(state: S, event: I): S;
  validateState?(state: unknown): S;
}

export interface SurfaceStore<S = unknown, I = unknown> {
  getSnapshot(): S;
  subscribe(listener: (state: S) => void): () => void;
  dispatch(event: I): S;
}

export interface SurfaceModule<M = unknown, S = unknown, I = unknown> {
  readonly FARI_ABI?: SurfaceABI;
  readonly FARI_PROFILE?: SurfaceProfile;
  readonly FARI_ENTRY?: string;
  readonly IntentTags?: Readonly<Record<string, number>>;
  render(model: M): SurfaceFrame<I>;
  initialState?(): S;
  update?(state: S, event: I): S;
  validateState?(state: unknown): S;
  validateIntent?(intent: unknown): I;
  resolveBinding?(binding: SurfaceBinding<I>, rawValue?: unknown): I;
  machine?: SurfaceMachine<S, I>;
}

export interface IntentContext {
  readonly key: string;
  readonly slot: number;
  readonly event: string;
  readonly rev: number;
  readonly revision: number;
  readonly target?: Element;
}

export interface SlotContext {
  readonly name: string;
  readonly param?: string;
  readonly key: string;
  readonly signal: AbortSignal;
  readonly node: SurfaceNode;
}

export interface SlotHandle {
  update?(ctx: SlotContext): void;
  detach?(): void;
  unmount?(): void;
  destroy?(): void;
}

export type SlotCleanup = () => void;

export type SlotAdapter =
  | ((el: Element, ctx: SlotContext) => SlotCleanup | SlotHandle | void)
  | {
      mount(el: Element, ctx: SlotContext): SlotCleanup | SlotHandle | void;
      update?(ctx: SlotContext): void;
    }
  | {
      readonly module: SurfaceModule<any, any, any>;
      read?: () => any;
      initialModel?: any;
      initialState?: any;
      onIntent?: (intent: any, ctx: IntentContext) => void;
      resolveRoute?: RouteResolver;
      slots?: Readonly<Record<string, SlotAdapter>>;
      onError?: ErrorHandler;
      scope?: string | (() => string);
    };

export type RouteResolver = (route: string, params?: unknown) => string | null | undefined;
export type ErrorHandler = (error: unknown, phase: HostErrorPhase) => void;

export interface ReadSnapshot<M = unknown, S = unknown> {
  readonly model: M;
  readonly state?: S;
  readonly scope?: string;
}

export interface MountSurfaceOptions<M = unknown, S = unknown, I = unknown> {
  read?: () => ReadSnapshot<M, S> | M;
  init?: () => ReadSnapshot<M, S> | M;
  readonly initialModel?: M;
  readonly initialState?: S;
  onIntent?(intent: I, ctx: IntentContext): void;
  commit?(nextState: S | null, intent: I, ctx: IntentContext): void;
  resolveRoute?: RouteResolver;
  readonly slots?: Readonly<Record<string, SlotAdapter>>;
  onError?: ErrorHandler;
  readonly scope?: string | (() => string);
  readonly effectPolicy?: EffectPolicy | Readonly<Record<string, EffectPolicy>>;
  readonly store?: SurfaceStore<S, I>;
  readonly focusFallback?: HTMLElement | null;
  readonly immediate?: boolean;
  readonly document?: Document;
  readonly raf?: false | ((cb: FrameRequestCallback) => number);
  readonly cancelRaf?: (id: number) => void;
  readonly AbortController?: typeof AbortController;
}

export interface SurfaceHandle<M = unknown, S = unknown, I = unknown> {
  refresh(retry?: boolean | { readonly retry?: boolean }): boolean;
  setModel(next: M): boolean;
  stage(next: M): boolean;
  dispatch(intent: I): S | null;
  setVisible(visible: boolean): void;
  flush(): boolean;
  detach(): void;
  state(): S | null;
  isMounted(): boolean;
}

export interface EffectContext {
  readonly signal: AbortSignal;
  readonly scope: string;
  readonly seq: number;
}

export type EffectHandler<S = unknown, I = unknown> = (
  state: S,
  intent: I,
  ctx: EffectContext,
) => unknown | Promise<unknown>;

export type EffectSpec<S = unknown, I = unknown> =
  | EffectHandler<S, I>
  | {
      readonly run: EffectHandler<S, I>;
      readonly policy?: EffectPolicy;
    };

export interface ApplicationReadSnapshot<M = unknown, S = unknown> {
  readonly model: M;
  readonly state?: S;
  readonly scope: string;
}

export interface ApplicationSpec<M = unknown, S = unknown, I = unknown>
  extends Omit<MountSurfaceOptions<M, S, I>, "read" | "commit"> {
  readonly module?: SurfaceModule<M, S, I>;
  readonly mod?: SurfaceModule<M, S, I>;
  readonly surface?: SurfaceModule<M, S, I>;
  read(): ApplicationReadSnapshot<M, S>;
  commit(next: S | null, intent: I, ctx: IntentContext): void;
  readonly effects?: Readonly<Record<string, EffectSpec<S, I>>>;
}

export interface AppHandle<M = unknown, S = unknown, I = unknown>
  extends SurfaceHandle<M, S, I> {}

export declare function isSafeRouteUrl(url: unknown): url is string;

export declare function mountSurface<M = unknown, S = unknown, I = unknown>(
  el: Element,
  mod: SurfaceModule<M, S, I>,
  opts?: MountSurfaceOptions<M, S, I>,
): SurfaceHandle<M, S, I>;

export declare function mountApplication<M = unknown, S = unknown, I = unknown>(
  el: Element,
  spec: ApplicationSpec<M, S, I>,
): AppHandle<M, S, I>;

export declare function mountApplication<M = unknown, S = unknown, I = unknown>(
  el: Element,
  mod: SurfaceModule<M, S, I>,
  opts: Omit<ApplicationSpec<M, S, I>, "module" | "mod" | "surface">,
): AppHandle<M, S, I>;
