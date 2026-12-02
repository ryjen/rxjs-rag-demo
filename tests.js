/* global rxjs, RagDemo */
'use strict';
(() => {
  const output=document.getElementById('results');
  if (!globalThis.RagDemo) { output.textContent='FAIL: RxJS unavailable'; return; }
  const cases=[
    ['immediate','ab-------|','----xy---|'],
    ['debounced','ab-------|','-------y-|'],
    ['cancel','ab-------|','-------y-|']
  ];
  const lines=[];
  function run(name,fn) {
    try { const scheduler=new rxjs.testing.TestScheduler((a,b)=>{if(JSON.stringify(a)!==JSON.stringify(b)) throw Error(JSON.stringify({actual:a,expected:b}));}); scheduler.run(fn); lines.push('PASS '+name); }
    catch(e){lines.push('FAIL '+name+' '+e.message);}
  }
  for(const [strategy,input,expected] of cases) run(strategy,({hot,cold,expectObservable})=>{
    const source=hot(input,{a:{text:'alpha',revision:1},b:{text:'beta',revision:2}});
    const result=RagDemo.pipeline(source,strategy,2,q=>cold('----(r|)',{r:q.text==='alpha'?'x':'y'}));
    expectObservable(result).toBe(expected);
  });
  run('immediate cancellation on new input',({hot,cold,expectObservable,expectSubscriptions})=>{
    const old=cold('------x|'), next=cold('--y|');
    const source=hot('a----b------|',{a:{text:'alpha',revision:1},b:{text:'beta',revision:2}});
    expectObservable(RagDemo.pipeline(source,'cancel',2,q=>q.text==='alpha'?old:next)).toBe('---------y--|');
    expectSubscriptions(old.subscriptions).toBe('--^--!');
  });
  run('error recovery',({hot,cold,expectObservable})=>{
    const source=hot('a----b------|',{a:{text:'alpha',revision:1},b:{text:'beta',revision:2}});
    const result=RagDemo.pipeline(source,'cancel',2,q=>q.text==='alpha'?cold('#',undefined,'oops'):cold('--(y|)'));
    expectObservable(result).toBe('--e------y--|',{e:{query:'alpha',revision:1,error:'oops'},y:'y'});
  });
  run('conventional cancellation after debounce',({hot,cold,expectObservable,expectSubscriptions})=>{
    const old=cold('------x|'), next=cold('--y|');
    const source=hot('a----b------|',{a:{text:'alpha',revision:1},b:{text:'beta',revision:2}});
    expectObservable(RagDemo.pipeline(source,'debounced',2,q=>q.text==='alpha'?old:next)).toBe('---------y--|');
    expectSubscriptions(old.subscriptions).toBe('--^----!');
  });
  run('distinct normalized queries retain identity across A-B-A',({hot,cold,expectObservable})=>{
    const source=hot('abcd----|',{a:{text:'alpha',revision:1},b:{text:' alpha ',revision:2},c:{text:'beta',revision:3},d:{text:'alpha',revision:4}});
    expectObservable(RagDemo.pipeline(source,'immediate',2,q=>cold('--(r|)',{r:q.revision}))).toBe('--x-yz--|',{x:1,y:3,z:4});
  });
  output.textContent=lines.join('\n');
})();