'use strict';
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const vm = require('node:vm');
const {test} = require('node:test');

function setup() {
  const calls = {data:0, reheat:0, options:{}, forces:{}};
  const forces = new Map();
  const graph = new Proxy({}, {get:(_,key)=>key === 'd3Force' ? name=>{
    if (!forces.has(name)) {
      calls.forces[name] = {};
      const force = new Proxy({}, {get:(_,setting)=>value=>{
        calls.forces[name][setting] = value;
        return force;
      }});
      forces.set(name,force);
    }
    return forces.get(name);
  } : value=>{
    if (key === 'graphData') { calls.data++; calls.graphData = value; }
    if (key === 'd3ReheatSimulation') calls.reheat++;
    calls.options[key] = value;
    return graph;
  }});
  const context = vm.createContext({
    ForceGraph:function(){return graph;},
    ResizeObserver:class{observe(){}},
  });
  vm.runInContext(readFileSync(join(__dirname,'web/topology.js'),'utf8'), context);
  context.element = {addEventListener(){},getBoundingClientRect:()=>({width:1000,height:540})};
  context.callbacks = {onNodeClick(){},onLinkClick(){},onNodeHover(){},onDrag(){}};
  const topology = vm.runInContext('new TopologyGraph(element, callbacks)',context);
  return {topology,calls};
}

const nodes = [{id:'a'},{id:'b'}];
const links = [{a:'a',b:'b',in_flight:0}];

test('counter updates preserve physics objects and do not restart layout',()=>{
  const {topology,calls} = setup();
  topology.update(nodes,links,null,null,null);
  const node = topology.nodes.get('a'), link = topology.links.get('a/b');
  Object.assign(node,{x:42,y:9,fx:42,fy:9});
  link.source = node;
  const snapshot = {...nodes[0],blobs:17};
  topology.update([snapshot,nodes[1]],[{...links[0],in_flight:1}],null,null,null);
  assert.equal(calls.data,1);
  assert.equal(topology.nodes.get('a'),node);
  assert.equal(topology.links.get('a/b'),link);
  assert.equal(node.snapshot,snapshot);
  assert.equal(node.x,42);
  assert.equal(node.fx,42);
  assert.equal(link.source,node);
  assert.equal(topology.linkColor(link),'#3b8b79');
});

test('same-size topology replacement restarts layout and drops removed objects',()=>{
  const {topology,calls} = setup();
  topology.update(nodes,links,null,null,null);
  topology.update([nodes[0],{id:'c'}],[{a:'a',b:'c'}],null,null,null);
  assert.equal(calls.data,2);
  assert.equal(topology.nodes.has('b'),false);
  assert.equal(topology.links.has('a/b'),false);
  assert.equal(calls.graphData.links[0].target,'c');
});

test('selection updates repaint without changing topology',()=>{
  const {topology,calls} = setup();
  topology.update(nodes,links,'a','b','a/b');
  assert.equal(topology.nodeColor(topology.nodes.get('a')),'#ffffff');
  assert.equal(topology.nodeColor(topology.nodes.get('b')),'#5ce1b5');
  assert.equal(topology.linkColor(topology.links.get('a/b')),'#dbe8fc');
  topology.update(nodes,links,'b',null,null);
  assert.equal(calls.data,1);
  assert.equal(topology.nodeColor(topology.nodes.get('a')),'#75a5ff');
});

test('dragging pins nodes and reset releases them and reheats once',()=>{
  const {topology,calls} = setup();
  topology.update(nodes,links,null,null,null);
  const node = topology.nodes.get('a');
  Object.assign(node,{x:20,y:30});
  calls.options.onNodeDragEnd(node);
  assert.equal(node.fx,20);
  assert.equal(node.fy,30);
  topology.resetLayout();
  assert.equal('fx' in node,false);
  assert.equal('fy' in node,false);
  assert.equal(calls.reheat,1);
});


test('labels show only the compact name and blob count',()=>{
  const {topology,calls} = setup();
  topology.update([{id:'n1',config:{name:'Node 1'},blobs:267}],[],null,null,null);
  let label;
  calls.options.nodeCanvasObject(topology.nodes.get('n1'),{fillText:text=>label=text},3);
  assert.equal(label,'Node1: 267');
});


function bundledRenderer() {
  const source = readFileSync(join(__dirname,'web/force-graph.min.js'),'utf8');
  // Expose the pinned bundle's Canvas renderer only inside the test VM.
  const instrumented = source.replace('return ts});','ts.testCanvas=Va;return ts});');
  assert.notEqual(instrumented,source);
  const context = vm.createContext({setTimeout,clearTimeout,setInterval,clearInterval,performance,window:{}});
  vm.runInContext(instrumented,context);
  return context.ForceGraph.testCanvas;
}

function demoGraph() {
  return {
    nodes:Array.from({length:6},(_,i)=>({id:`n${i+1}`})),
    links:[{source:'n1',target:'n2'},{source:'n1',target:'n6'},
      ...Array.from({length:4},(_,i)=>({source:`n${i+2}`,target:`n${i+3}`}))],
  };
}

test('the bundled solver lays out the demo without crossing edges',async()=>{
  const CanvasGraph = bundledRenderer();
  const renderer = new CanvasGraph({});
  const {topology,calls} = setup();
  const graph = demoGraph();
  topology.update(graph.nodes,graph.links.map(link=>({a:link.source,b:link.target})),null,null,null);
  renderer.d3Force('link').distance(calls.forces.link.distance);
  renderer.d3Force('charge').strength(calls.forces.charge.strength).theta(calls.forces.charge.theta);
  await new Promise(resolve=>renderer.d3AlphaDecay(calls.options.d3AlphaDecay).warmupTicks(calls.options.cooldownTicks)
    .onFinishUpdate(resolve).graphData(graph));
  const turn = (a,b,c)=>(b.x-a.x)*(c.y-a.y)-(b.y-a.y)*(c.x-a.x);
  for (let i=0;i<graph.links.length;i++) {
    for (let j=i+1;j<graph.links.length;j++) {
      const {source:a,target:b} = graph.links[i], {source:c,target:d} = graph.links[j];
      if (a===c||a===d||b===c||b===d) continue;
      assert.ok(!(turn(a,b,c)*turn(a,b,d)<0&&turn(c,d,a)*turn(c,d,b)<0));
    }
  }
});

test('all six hit regions retain the Canvas transform',async()=>{
  const CanvasGraph = bundledRenderer();
  const {calls} = setup();
  let depth=0;
  const circles=[];
  const ctx={
    save(){depth++;},
    restore(){assert.ok(depth>0,'Canvas transform stack underflow');depth--;},
    beginPath(){},
    arc(x,y,r){circles.push({x,y,r,depth});},
    fill(){},
  };
  const renderer = new CanvasGraph(ctx).isShadow(true).nodeRelSize(5).nodeColor('__indexColor').globalScale(7);
  if (calls.options.nodePointerAreaPaint) {
    renderer.nodeCanvasObject((node,context,scale)=>calls.options.nodePointerAreaPaint(node,node.__indexColor,context,scale));
  }
  const graph={nodes:Array.from({length:6},(_,i)=>({id:`n${i+1}`,x:i*20,y:i*10,__indexColor:`rgb(${i+1},0,0)`})),links:[]};
  await new Promise(resolve=>renderer.onFinishUpdate(resolve).graphData(graph));
  renderer.tickFrame();
  assert.equal(circles.length,6);
  assert.ok(circles.every(circle=>circle.depth===1));
  assert.equal(depth,0);
});
