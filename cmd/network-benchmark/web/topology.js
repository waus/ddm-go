'use strict';

class TopologyGraph {
  constructor(element, callbacks) {
    this.nodes = new Map();
    this.links = new Map();
    this.selected = null;
    this.linking = null;
    this.selectedConnection = null;
    this.fitPending = false;
    this.fitTicks = 0;
    this.nodeColor = node => node.id === this.linking ? '#5ce1b5' : node.id === this.selected ? '#ffffff' : '#75a5ff';
    this.linkColor = link => this.key(link.snapshot) === this.selectedConnection ? '#dbe8fc' : link.snapshot.in_flight ? '#3b8b79' : '#334760';
    this.graph = new ForceGraph(element)
      .backgroundColor('#0c1421')
      .nodeRelSize(5)
      .nodeVal(1)
      .nodeColor(this.nodeColor)
      .nodeLabel(() => '')
      .linkColor(this.linkColor)
      .linkWidth(link => this.key(link.snapshot) === this.selectedConnection ? 2.5 : 0.8)
      .linkHoverPrecision(8)
      .linkLabel(link => `${link.snapshot.a} ↔ ${link.snapshot.b}`)
      .linkDirectionalParticles(0)
      .autoPauseRedraw(true)
      .minZoom(0.005)
      .maxZoom(20)
      .d3AlphaDecay(0.035)
      .cooldownTicks(180)
      .cooldownTime(6000)
      .nodeCanvasObjectMode(() => 'after')
      .nodeCanvasObject((node, ctx, scale) => {
        if (node.id !== this.selected && (scale < 2 || this.nodes.size > 300 && scale < 4)) return;
        ctx.font = `${12 / scale}px sans-serif`;
        ctx.textAlign = 'center';
        ctx.fillStyle = '#dbe8fc';
        const name = node.snapshot.config.name.replace(/^Node\s+(\d+)$/, 'Node$1').slice(0, 32);
        ctx.fillText(`${name}: ${node.snapshot.blobs}`, node.x, node.y + 5 + 14 / scale);
      })
      .onNodeClick(callbacks.onNodeClick)
      .onLinkClick(callbacks.onLinkClick)
      .onNodeHover(callbacks.onNodeHover)
      .onNodeDrag(() => callbacks.onDrag(true))
      .onNodeDragEnd(node => {
        node.fx = node.x;
        node.fy = node.y;
        callbacks.onDrag(false);
      })
      .onEngineTick(() => {
        if (this.fitPending && ++this.fitTicks === 1) this.graph.zoomToFit(0, 30);
      })
      .onEngineStop(() => {
        if (this.fitPending) this.fit();
      });
    this.graph.d3Force('link').distance(30);
    this.graph.d3Force('charge').strength(-100).theta(1);
    // Stop following the layout as soon as the user starts navigating.
    for (const event of ['pointerdown', 'wheel']) element.addEventListener(event, () => this.fitPending = false, {passive:true});
    this.resizeObserver = new ResizeObserver(() => {
      const rect = element.getBoundingClientRect();
      this.graph.width(rect.width).height(rect.height);
    });
    this.resizeObserver.observe(element);
    const rect = element.getBoundingClientRect();
    this.graph.width(rect.width).height(rect.height);
  }

  key(link) {
    return `${link.a}/${link.b}`;
  }

  update(nodes, links, selected, linking, selectedConnection) {
    this.selected = selected;
    this.linking = linking;
    this.selectedConnection = selectedConnection;
    const firstLoad = !this.nodes.size && nodes.length > 0;
    let changed = nodes.length !== this.nodes.size || links.length !== this.links.size;
    const nextNodes = new Map(nodes.map(snapshot => {
      let node = this.nodes.get(snapshot.id);
      if (!node) { node = {id:snapshot.id}; changed = true; }
      node.snapshot = snapshot;
      return [node.id, node];
    }));
    const nextLinks = new Map(links.map(snapshot => {
      const key = this.key(snapshot);
      let link = this.links.get(key);
      if (!link) { link = {source:snapshot.a, target:snapshot.b}; changed = true; }
      link.snapshot = snapshot;
      return [key, link];
    }));
    this.nodes = nextNodes;
    this.links = nextLinks;
    if (changed) {
      this.fitPending = firstLoad;
      this.fitTicks = 0;
      const smallGraph = nodes.length < 100;
      this.graph.d3Force('link').distance(smallGraph ? 30 : 65);
      this.graph.d3Force('charge').theta(smallGraph ? 0 : 1);
      this.graph.d3AlphaDecay(smallGraph ? 0.01 : 0.035)
        .cooldownTicks(smallGraph ? 500 : 180)
        .cooldownTime(smallGraph ? 12000 : 6000);
      this.graph.graphData({nodes:[...this.nodes.values()], links:[...this.links.values()]});
    }
    // Counters and selection repaint without restarting the force simulation.
    this.graph.nodeColor(node => this.nodeColor(node)).linkColor(link => this.linkColor(link));
  }

  fit() {
    this.fitPending = false;
    this.graph.zoomToFit(0, 30);
  }

  resetLayout() {
    for (const node of this.nodes.values()) {
      delete node.fx;
      delete node.fy;
    }
    this.fitPending = true;
    this.fitTicks = 0;
    this.graph.d3ReheatSimulation();
  }
}
