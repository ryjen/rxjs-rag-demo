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
  let input$, subscriptions = [], scripted = [], origin, current = '', revision = 0, views = [];
  const log = message => {
    const trace = $('trace');
    trace.textContent = (trace.textContent + '+' + Math.round(performance.now()-origin) + 'ms ' + message + '\n').split('\n').slice(-101).join('\n');
    trace.scrollTop = trace.scrollHeight;
  };
  function stopScript() { scripted.forEach(clearTimeout); scripted = []; }
  function reset() {
    stopScript(); subscriptions.forEach(s => s.unsubscribe()); subscriptions = [];
    input$ = new rxjs.Subject(); origin = performance.now(); current = ''; revision = 0; views = [];
    $('query').value = ''; $('trace').textContent = ''; $('cards').replaceChildren();
    const delay = Number($('delay').value), latency = Number($('latency').value);
    $('delayValue').textContent = delay+' ms'; $('latencyValue').textContent = latency+' ms';
    for (const [id, title, operators] of strategies) {
      const card = document.createElement('article');
      card.innerHTML = '<h2></h2><code></code><div class="metrics"><span><strong>0</strong>Started</span><span><strong>0</strong>Completed</span><span><strong>0</strong>Cancelled</span></div><div class="stages" aria-label="Latest query lifecycle"></div><p class="status" role="status">Idle</p><p class="answer">No results yet.</p>';
      card.querySelector('h2').textContent = title; card.querySelector('code').textContent = operators;
      $('cards').append(card);
      const counts = [0,0,0], counters = card.querySelectorAll('strong'), status = card.querySelector('.status'), answer = card.querySelector('.answer');
      const stages = ['Input', 'Debounce', 'Embed', 'Retrieve', 'Generate', 'Complete'];
      const pills = stages.map(name => {
        const pill = document.createElement('span');
        pill.className = 'stage'; pill.textContent = name;
        card.querySelector('.stages').append(pill);
        return pill;
      });
      function stage(index) {
        pills.forEach((pill, i) => {
          const skipped = id === 'immediate' && i === 1;
          pill.dataset.state = skipped ? 'skipped' : i === index ? (index === 5 ? 'done' : 'active') : i < index ? 'done' : 'pending';
          pill.removeAttribute('aria-current');
          if (!skipped && i === index) pill.setAttribute('aria-current', 'step');
          pill.setAttribute('aria-label', stages[i] + ': ' + pill.dataset.state);
        });
      }
      views.push(query => {
        stage(query.length < 3 || id === 'immediate' ? 0 : 1);
        answer.textContent = query.length < 3 ? 'Enter at least three characters.' : 'Waiting for the latest result…';
        status.textContent = query.length < 3 ? 'Idle' : id === 'immediate' ? 'Starting…' : 'Debouncing…';
      });
      stage(-1);
      const inc = i => { counts[i]++; counters[i].textContent = counts[i]; };
      const retrieve = ({text: query, revision: requestRevision}) => new rxjs.Observable(subscriber => {
        inc(0); log(id+' START '+query);
        const update = (index, label) => { if (requestRevision === revision) { stage(index); status.textContent = label; } };
        update(2, 'Embedding (simulated)…');
        let completed = false;
        const handles = [setTimeout(() => { update(3, 'Retrieving documents…'); log(id+' RETRIEVE '+query); }, latency * .25),
          setTimeout(() => { update(4, 'Generating (simulated)…'); log(id+' GENERATE '+query); }, latency * .60),
          setTimeout(() => {
          const words = query.toLowerCase().match(/[a-z0-9]+/g) || [];
          const ranked = corpus.map(doc => ({doc,score:words.filter(w=>doc.join(' ').toLowerCase().includes(w)).length})).sort((a,b)=>b.score-a.score);
          completed = true; inc(1);
          subscriber.next({query, revision: requestRevision, document: ranked[0].score ? ranked[0].doc : null});
          subscriber.complete();
        }, latency)];
        return () => { handles.forEach(clearTimeout); if (!completed) { inc(2); log(id+' CANCEL '+query); } };
      });
      subscriptions.push(RagDemo.pipeline(input$,id,delay,retrieve).subscribe(result => {
        const stale = result.revision !== revision;
        log(id+' '+(stale?'STALE':result.error?'ERROR':'RESULT')+' '+result.query);
        if (stale) return;
        if (result.error) { status.textContent = 'Error'; stage(-1); } else { stage(5); status.textContent = 'Complete'; }
        answer.textContent = result.query+': '+(result.error || (result.document ? result.document[1]+' [Source: '+result.document[0]+']' : 'No matching document.'));
      }));
    }
  }
  function emit(q) {
    const normalized = q.trim();
    if (normalized === current) return;
    current = normalized; revision++;
    log('INPUT #'+revision+' '+q);
    views.forEach(view => view(current));
    input$.next({ text: current, revision });
  }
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