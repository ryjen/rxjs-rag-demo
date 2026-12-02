/* global rxjs */
'use strict';
globalThis.RagDemo = (() => {
  if (!globalThis.rxjs) return null;
  const { EMPTY, timer, map, distinctUntilChanged, mergeMap, switchMap, debounceTime, catchError, of, defer } = rxjs;
  function pipeline(input$, strategy, delay, retrieve, scheduler) {
    const query$ = input$.pipe(map(q => ({ ...q, text: q.text.trim() })), distinctUntilChanged((a, b) => a.text === b.text));
    const request = q => q.text.length < 3 ? EMPTY : defer(() => retrieve(q)).pipe(
      catchError(error => of({ query: q.text, revision: q.revision, error: String(error) }))
    );
    if (strategy === 'immediate') return query$.pipe(mergeMap(request));
    if (strategy === 'debounced') return query$.pipe(debounceTime(delay, scheduler), switchMap(request));
    if (strategy === 'cancel') return query$.pipe(switchMap(q => q.text.length < 3 ? EMPTY :
      timer(delay, scheduler).pipe(switchMap(() => request(q)))));
    throw new Error('Unknown strategy');
  }
  return { pipeline };
})();