import {
  useEffect,
  useRef,
  useState,
  type PointerEvent,
  type RefObject,
} from "react";

export function useWireDrag(
  scene: RefObject<HTMLDivElement | null>,
  connect: (target: string, source: string) => void,
  selectSource: (source: string | null) => void,
) {
  const active = useRef<{ x: number; y: number; moved: boolean } | null>(null);
  const suppressClick = useRef(false);
  const [draft, setDraft] = useState<string | null>(null);
  const cancel = () => {
    suppressClick.current = true;
    active.current = null;
    setDraft(null);
    selectSource(null);
  };
  useEffect(() => {
    const escape = (event: KeyboardEvent) => {
      if (event.key === "Escape" && active.current) {
        event.preventDefault();
        suppressClick.current = true;
        active.current = null;
        setDraft(null);
        selectSource(null);
      }
    };
    const blur = () => {
      active.current = null;
      setDraft(null);
      selectSource(null);
    };
    window.addEventListener("keydown", escape);
    window.addEventListener("blur", blur);
    return () => {
      window.removeEventListener("keydown", escape);
      window.removeEventListener("blur", blur);
    };
  }, [selectSource]);
  const handlers = (source: string) => ({
    onPointerDown(event: PointerEvent<HTMLButtonElement>) {
      if (event.button !== 0) return;
      suppressClick.current = false;
      active.current = { x: event.clientX, y: event.clientY, moved: false };
      event.currentTarget.setPointerCapture(event.pointerId);
    },
    onPointerMove(event: PointerEvent<HTMLButtonElement>) {
      const drag = active.current,
        root = scene.current;
      if (
        !drag ||
        !root ||
        (Math.hypot(event.clientX - drag.x, event.clientY - drag.y) < 4 &&
          !drag.moved)
      )
        return;
      drag.moved = true;
      selectSource(source);
      const canvas = root.closest(".fb-canvas");
      const scroller =
        canvas && getComputedStyle(canvas).overflowY === "auto"
          ? canvas
          : root.closest(".fb-body");
      if (scroller) {
        const bounds = scroller.getBoundingClientRect();
        if (event.clientY > bounds.bottom - 36) scroller.scrollTop += 18;
        if (event.clientY < bounds.top + 36) scroller.scrollTop -= 18;
      }
      const bounds = root.getBoundingClientRect(),
        port = event.currentTarget.getBoundingClientRect();
      const x = port.left + port.width / 2 - bounds.left,
        y = port.top + port.height / 2 - bounds.top;
      const endX = event.clientX - bounds.left,
        endY = event.clientY - bounds.top;
      const bend = Math.max(30, Math.abs(endY - y) / 2);
      setDraft(
        `M ${x} ${y} C ${x} ${y + bend}, ${endX} ${endY - bend}, ${endX} ${endY}`,
      );
    },
    onPointerUp(event: PointerEvent<HTMLButtonElement>) {
      const drag = active.current;
      active.current = null;
      setDraft(null);
      if (!drag?.moved) return;
      suppressClick.current = true;
      const target = document
        .elementFromPoint(event.clientX, event.clientY)
        ?.closest<HTMLElement>("[data-port]");
      const port = target?.dataset.port;
      selectSource(null);
      if (target && scene.current?.contains(target) && port?.endsWith(":in"))
        connect(port.slice(0, -3), source);
    },
    onPointerCancel: cancel,
    onLostPointerCapture() {
      if (active.current?.moved) cancel();
      else active.current = null;
    },
  });
  return {
    draft,
    handlers,
    consumeClick: () => {
      const value = suppressClick.current;
      suppressClick.current = false;
      return value;
    },
  };
}
