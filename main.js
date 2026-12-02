/* global rxjs, RagDemo */
'use strict';
(() => {
  const $ = id => document.getElementById(id);
  if (!globalThis.RagDemo) { $('failure').textContent = 'RxJS failed to load. Check your connection and reload.'; return; }
  const corpus = [
    ['Zero trust', 'Zero trust removes implicit trust based on network location and evaluates identity, device posture and resource policy.'],
    ['RAG', 'Retrieval-augmented generation retrieves documents and supplies relevant context before model generation.'],
    ['OAuth and DPoP', 'DPoP binds OAuth access tokens to a cryptographic key to reduce bearer token replay.'],
    ['RxJS', 'Debouncing coalesces input bursts. switchMap unsubscribes from stale inner observables.']
  ];
  const strategies = [
    ['immediate','Immediate','mergeMap'],
    ['debounced','Conventional debounce','debounceTime → switchMap'],
    ['cancel','Immediate cancellation','switchMap → timer → switchMap']
  ];
  let input$, subscriptions = [], scripted = [], origin, current = '';
  const log = message => {
    const trace = $('trace');
    trace.textContent = (trace.textContent + '+' + Math.round(performance.now()-origin) + 'ms ' + message + '\n').split('\n').slice(-101).join('\n');
    trace.scrollTop = trace.scrollHeight;
  };
  function stopScript() { scripted.forEach(clearTimeout); scripted = []; }
  function reset() {
    stopScript(); subscriptions.forEach(s => s.unsubscribe()); subscriptions = [];
    input$ = new rxjs.Subject(); origin = performance.now(); current = '';
    $('query').value = ''; $('trace').textContent = ''; $('cards').replaceChildren();
    const delay = Number($('delay').value), latency = Number($('latency').value);
    $('delayValue').textContent = delay+' ms'; $('latencyValue').textContent = latency+' ms';
    for (const [id, title, operators] of strategies) {
      const card = document.createElement('article');
      card.innerHTML = '<h2></h2><code></code><div class="metrics"><span><strong>0</strong>Started</span><span><strong>0</strong>Completed</span><span><strong>0</strong>Cancelled</span></div><p class="status">Idle</p><p class="answer">No results yet.</p>';
      card.querySelector('h2').textContent = title; card.querySelector('code').textContent = operators;
      $('cards').append(card);
      const counts = [0,0,0], counters = card.querySelectorAll('strong'), status = card.querySelector('.status'), answer = card.querySelector('.answer');
      let active = 0;
      const inc = i => { counts[i]++; counters[i].textContent = counts[i]; };
      const retrieve = query => new rxjs.Observable(subscriber => {
        inc(0); active++; status.textContent = active+' active'; log(id+' START '+query);
        let completed = false;
        const handle = setTimeout(() => {
          const words = query.toLowerCase().match(/[a-z0-9]+/g) || [];
          const ranked = corpus.map(doc => ({doc,score:words.filter(w=>doc.join(' ').toLowerCase().includes(w)).length})).sort((a,b)=>b.score-a.score);
          completed = true; inc(1);
          subscriber.next({query, document: ranked[0].score ? ranked[0].doc : null});
          subscriber.complete();
        }, latency);
        return () => { clearTimeout(handle); active--; if (!completed) { inc(2); log(id+' CANCEL '+query); } status.textContent = active ? active+' active' : 'Idle'; };
      });
      subscriptions.push(RagDemo.pipeline(input$,id,delay,retrieve).subscribe(result => {
        const stale = result.query !== current;
        answer.textContent = (stale?'STALE — ':'')+result.query+': '+(result.error || (result.document ? result.document[1]+' [Source: '+result.document[0]+']' : 'No matching document.'));
        log(id+' '+(stale?'STALE':'RESULT')+' '+result.query);
      }));
    }
  }
  function emit(q) { current=q.trim(); log('INPUT '+q); input$.next(q); }
  $('query').addEventListener('input',()=>{stopScript();emit($('query').value);});
  $('reset').addEventListener('click',reset);
  for(const id of ['delay','latency']) $(id).addEventListener('change',reset);
  $('simulate').addEventListener('click',()=>{
    reset(); const first='zero trust', second='zero trust security', step=80;
    const schedule=(q,t)=>scripted.push(setTimeout(()=>{$('query').value=q;emit(q);},t));
    for(let i=1;i<=first.length;i++) schedule(first.slice(0,i),i*step);
    const offset=first.length*step+Number($('delay').value)+100;
    for(let i=first.length+1;i<=second.length;i++) schedule(second.slice(0,i),offset+(i-first.length)*step);
  });
  reset();
})();