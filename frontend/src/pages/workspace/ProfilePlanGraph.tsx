// T1.1 — ReactFlow DAG renderer for the Query Profile operator tree.
// Replaces the collapsible nested list with a pan/zoomable graph. Layout:
// top-down recursive, leaf-count weighted to avoid sibling overlap. Custom
// node card mirrors the visual semantics of the previous list (bottleneck
// nodes get an amber border + badge, stats row at bottom).
import { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Background,
  Controls,
  MiniMap,
  Position,
  ReactFlow,
  ReactFlowProvider,
  Handle,
  MarkerType,
  type Edge,
  type Node,
  type NodeProps,
  type NodeTypes,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { Maximize2, X } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { createPortal } from 'react-dom';

export interface PlanNode {
  id: string;
  name: string;
  detail: string | null;
  children: string[];
  rows?: number;
  time_ms?: number;
  time_label?: string;
  time_pct?: number;
  bottleneck?: boolean;
  bytes_scanned?: number;
  memory_spill_bytes?: number;
  partitions_scanned?: number;
  partitions_total?: number;
}

const NODE_WIDTH = 240;
const NODE_HEIGHT = 92;
const ROW_GAP = 120;
const COL_GAP = 60;
const SLOT = NODE_WIDTH + COL_GAP; // horizontal step per leaf slot

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MB`;
  return `${(n / 1024 / 1024 / 1024).toFixed(2)} GB`;
}

/* ─── Custom node card ─────────────────────────────────────────────────── */
interface FlowData extends Record<string, unknown> {
  node: PlanNode;
}

function PlanNodeCard({ data }: NodeProps) {
  const { node } = data as FlowData;
  return (
    <div
      className={cn(
        'rounded-md border bg-card text-card-foreground shadow-sm px-3 py-2 text-left',
        node.bottleneck
          ? 'border-amber-400/80 bg-amber-50 dark:bg-amber-950/40'
          : 'border-border',
      )}
      style={{ width: NODE_WIDTH, minHeight: NODE_HEIGHT }}
    >
      <Handle type="target" position={Position.Top} className="!bg-muted-foreground" />
      <div className="flex items-center gap-1.5">
        <span className="text-sm font-semibold truncate">{node.name}</span>
        {node.bottleneck && (
          <span className="rounded bg-amber-500/20 px-1 text-[10px] font-semibold uppercase text-amber-700 dark:text-amber-300">
            bottleneck
          </span>
        )}
      </div>
      {node.detail && (
        <div className="mt-0.5 text-[11px] text-muted-foreground truncate" title={node.detail}>
          {node.detail}
        </div>
      )}
      <div className="mt-1 flex flex-wrap gap-x-2 gap-y-0.5 text-[10px] tabular text-muted-foreground">
        {node.rows != null && <span>{node.rows.toLocaleString()} rows</span>}
        {node.bytes_scanned != null && <span>{formatBytes(node.bytes_scanned)}</span>}
        {node.partitions_total != null && (
          <span>
            part {node.partitions_scanned ?? 0}/{node.partitions_total}
          </span>
        )}
        {node.memory_spill_bytes != null && node.memory_spill_bytes > 0 && (
          <span className="text-amber-600 dark:text-amber-400">
            spill {formatBytes(node.memory_spill_bytes)}
          </span>
        )}
        {node.time_label && <span>{node.time_label}</span>}
        {node.time_pct != null && <span className="font-medium">{node.time_pct}%</span>}
      </div>
      <Handle type="source" position={Position.Bottom} className="!bg-muted-foreground" />
    </div>
  );
}

const nodeTypes: NodeTypes = { plan: PlanNodeCard };

/* ─── Layout: leaf-count weighted top-down ─────────────────────────────── */
function layout(
  nodes: PlanNode[],
  rootId: string,
): { flowNodes: Node[]; flowEdges: Edge[] } {
  const byId = new Map(nodes.map((n) => [n.id, n]));

  // Post-order: compute subtree leaf count.
  const leafCount = new Map<string, number>();
  const computeLeaves = (id: string, seen: Set<string>): number => {
    if (seen.has(id)) return 1; // guard against cycles (shouldn't happen for plans)
    seen.add(id);
    const n = byId.get(id);
    if (!n || n.children.length === 0) {
      leafCount.set(id, 1);
      return 1;
    }
    let total = 0;
    for (const cid of n.children) total += computeLeaves(cid, seen);
    leafCount.set(id, Math.max(1, total));
    return leafCount.get(id)!;
  };
  computeLeaves(rootId, new Set());

  // Pre-order: assign x by allocating left edge per subtree, x = leftEdge + (width/2)*SLOT
  const positions = new Map<string, { x: number; y: number }>();
  const assign = (id: string, depth: number, leftSlot: number, seen: Set<string>) => {
    if (seen.has(id)) return;
    seen.add(id);
    const n = byId.get(id);
    if (!n) return;
    const w = leafCount.get(id) ?? 1;
    const centerSlot = leftSlot + w / 2;
    positions.set(id, {
      x: centerSlot * SLOT - NODE_WIDTH / 2,
      y: depth * ROW_GAP,
    });
    let cursor = leftSlot;
    for (const cid of n.children) {
      const cw = leafCount.get(cid) ?? 1;
      assign(cid, depth + 1, cursor, seen);
      cursor += cw;
    }
  };
  assign(rootId, 0, 0, new Set());

  const flowNodes: Node[] = [];
  const flowEdges: Edge[] = [];
  for (const n of nodes) {
    const pos = positions.get(n.id);
    if (!pos) continue; // unreachable from root
    flowNodes.push({
      id: n.id,
      type: 'plan',
      position: pos,
      // [AUDIT 2026-07-14] Khai báo width/height rõ để `fitView` tính bounds
      // ngay lần render đầu — nếu để ReactFlow measure DOM, fitView chạy
      // với default 150×40 → tree tràn ra ngoài container.
      width: NODE_WIDTH,
      height: NODE_HEIGHT,
      data: { node: n } satisfies FlowData,
      sourcePosition: Position.Bottom,
      targetPosition: Position.Top,
    });
    for (const cid of n.children) {
      flowEdges.push({
        id: `${n.id}->${cid}`,
        source: n.id,
        target: cid,
        type: 'smoothstep',
        markerEnd: { type: MarkerType.ArrowClosed },
        style: { strokeWidth: 1.5, opacity: 0.7 },
      });
    }
  }
  return { flowNodes, flowEdges };
}

/* ─── Main exported component ──────────────────────────────────────────── */
interface Props {
  nodes: PlanNode[];
  rootId: string;
}

export function PlanGraph({ nodes, rootId }: Props) {
  const { t } = useTranslation();
  const { flowNodes, flowEdges } = useMemo(() => layout(nodes, rootId), [nodes, rootId]);
  // [ISS-35] Toggle full-screen overlay for big DAGs. The default 420px
  // container is too cramped for plans with >20 operator nodes; the
  // overlay covers the viewport so ops can drill into deep subtrees.
  const [fullscreen, setFullscreen] = useState(false);
  // Fullscreen must escape the dialog box: `fixed` inside the dialog content
  // (which is CSS-transformed to center it) was positioned against that box,
  // not the viewport. Portal into the dialog's overlay (untransformed,
  // fixed inset-0) — or <body> outside a dialog.
  const anchorRef = useRef<HTMLDivElement | null>(null);
  const [portalHost, setPortalHost] = useState<HTMLElement | null>(null);
  useEffect(() => {
    if (!fullscreen) return;
    const dialog = anchorRef.current?.closest('[role="dialog"]');
    setPortalHost((dialog?.parentElement as HTMLElement | null) ?? document.body);
  }, [fullscreen]);

  const graphInner = (
    <ReactFlowProvider>
      <ReactFlow
        nodes={flowNodes}
        edges={flowEdges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.2, maxZoom: 1, minZoom: 0.3 }}
        minZoom={0.2}
        maxZoom={1.5}
        proOptions={{ hideAttribution: true }}
      >
        <Background />
        <Controls showInteractive={false} />
        <MiniMap pannable zoomable className="!bg-muted" />
      </ReactFlow>
    </ReactFlowProvider>
  );

  return (
    <>
      <div ref={anchorRef} className="contents" />
      {/* [Audit 2026-05-26] Render only ONE ReactFlowProvider at a time.
          When fullscreen is open we skip the inline 420px container so
          we don't pay double-mount cost and the background graph isn't
          left in the tab order behind the aria-modal overlay. */}
      {!fullscreen && (
        <div className="relative h-full min-h-[420px] w-full overflow-hidden rounded-md border">
          {/* Toolbar — single fullscreen toggle, top-right, z-above ReactFlow. */}
          <div className="absolute right-2 top-2 z-10">
            <Button
              variant="outline"
              size="sm"
              className="h-7 px-2 text-xs bg-card/95 shadow-sm"
              onClick={() => setFullscreen(true)}
              title={t('workspace.planGraph.fullscreenTitle')}
            >
              <Maximize2 className="h-3.5 w-3.5 mr-1" />
              {t('workspace.planGraph.fullscreen')}
            </Button>
          </div>
          {graphInner}
        </div>
      )}

      {fullscreen && portalHost && createPortal(
        <div
          className="fixed inset-0 z-[60] bg-background"
          role="dialog"
          aria-modal="true"
          aria-label={t('workspace.planGraph.fullscreenAria')}
          // Clicks here must not count as "outside" the parent dialog.
          data-portal-safe=""
        >
          <div className="absolute right-3 top-3 z-10">
            <Button
              variant="outline"
              size="sm"
              className="h-8 px-2 bg-card/95 shadow-sm"
              onClick={() => setFullscreen(false)}
              title={t('workspace.planGraph.exitFullscreenTitle')}
            >
              <X className="h-4 w-4 mr-1" />
              {t('workspace.planGraph.close')}
            </Button>
          </div>
          <div className="h-screen w-screen">{graphInner}</div>
        </div>,
        portalHost,
      )}
    </>
  );
}
