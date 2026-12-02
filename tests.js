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
    const source=hot(input,{a:'alpha',b:'beta'});
    const result=RagDemo.pipeline(source,strategy,2,q=>cold('----(r|)',{r:q==='alpha'?'x':'y'}));
    expectObservable(result).toBe(expected);
  });
  run('immediate cancellation on new input',({hot,cold,expectObservable,expectSubscriptions})=>{
    const old=cold('------x|'), next=cold('--y|');
    const source=hot('a----b------|',{a:'alpha',b:'beta'});
    expectObservable(RagDemo.pipeline(source,'cancel',2,q=>q==='alpha'?old:next)).toBe('---------y--|');
    expectSubscriptions(old.subscriptions).toBe('--^--!');
  });
  run('error recovery',({hot,cold,expectObservable})=>{
    const source=hot('a----b------|',{a:'alpha',b:'beta'});
    const result=RagDemo.pipeline(source,'cancel',2,q=>q==='alpha'?cold('#',undefined,'oops'):cold('--(y|)'));
    expectObservable(result).toBe('--e------y--|',{e:{query:'alpha',error:'oops'},y:'y'});
  });
  output.textContent=lines.join('\n');
})();