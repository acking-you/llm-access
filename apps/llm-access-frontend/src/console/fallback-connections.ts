import { useLayoutEffect, useRef, useState } from "react";
import { API_ENTRY, type RouteGraph } from "./fallback-graph";

interface Connection {
  from: string;
  to: string;
  d: string;
}

/** Only topology or actual geometry changes require a canvas measurement. */
export function useFallbackConnections(graph: RouteGraph) {
  const scene = useRef<HTMLDivElement>(null);
  const [paths, setPaths] = useState<Connection[]>([]);
  const topology = JSON.stringify([
    { from: API_ENTRY, to: graph.entry },
    ...graph.stages.map((stage) => ({ from: stage.id, to: stage.next })),
  ]);

  useLayoutEffect(() => {
    const root = scene.current;
    if (!root) return;
    const links = JSON.parse(topology) as { from: string; to: string | null }[];
    let frame = 0;
    const measure = () => {
      frame = 0;
      const rect = root.getBoundingClientRect();
      const points = new Map<string, { x: number; y: number }>();
      root.querySelectorAll<HTMLElement>("[data-port]").forEach((element) => {
        const box = element.getBoundingClientRect();
        points.set(element.dataset.port!, {
          x: box.left + box.width / 2 - rect.left,
          y: box.top + box.height / 2 - rect.top,
        });
      });
      const next = links.flatMap((link) => {
        if (!link.to) return [];
        const start = points.get(`${link.from}:out`);
        const end = points.get(`${link.to}:in`);
        if (!start || !end) return [];
        const bend = Math.max(30, Math.abs(end.y - start.y) / 2);
        return [
          {
            from: link.from,
            to: link.to,
            d: `M ${start.x} ${start.y} C ${start.x} ${start.y + bend}, ${end.x} ${end.y - bend}, ${end.x} ${end.y}`,
          },
        ];
      });
      setPaths((previous) =>
        previous.length === next.length &&
        previous.every(
          (path, index) =>
            path.from === next[index].from &&
            path.to === next[index].to &&
            path.d === next[index].d,
        )
          ? previous
          : next,
      );
    };
    // A node resize can notify both its stage and the scene. Coalesce those
    // notifications and avoid ResizeObserver -> setState -> layout loops.
    const observer = new ResizeObserver(() => {
      if (!frame) frame = requestAnimationFrame(measure);
    });
    observer.observe(root);
    root
      .querySelectorAll(".fb-stage")
      .forEach((stage) => observer.observe(stage));
    measure();
    return () => {
      observer.disconnect();
      cancelAnimationFrame(frame);
    };
  }, [topology]);

  return { scene, paths };
}
