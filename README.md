# Reactive RAG search

Compare immediate search, conventional debouncing and immediate cancellation with real RxJS operators. The retrieval corpus is local and embedding and generation stages are simulated timers; no embedding model, LLM, API keys or query transmission.

## Run

Serve the repository root over HTTP (for example, `python3 -m http.server 8000`) and open localhost:8000. The page loads RxJS 7.8.2 from jsDelivr. Internet access is required for that dependency. No build step.

## Pages

In Settings → Pages, select Deploy from a branch, main, / (root). No custom Actions workflow or paid backend is required.

## Experiment

Type a query or click the scripted typing button. Compare started, completed and cancelled requests. Conventional debounce waits for the next stable query before cancelling the previous request; the outer switchMap cancels immediately. Clearing the query cancels work immediately only in the third strategy. Immediate mergeMap deliberately allows stale responses; they are labelled in the trace and cannot overwrite the latest answer. Each card shows lifecycle pills for the latest distinct query; Complete persists until new input. The immediate strategy skips Debounce. Older requests can still run concurrently, as shown by the trace and counters.

The simulated observable tears down its timer on unsubscribe. Real backend cancellation requires explicit propagation to the retriever and model runtime. Debouncing is not rate limiting.

## Verification

Open tests.html in the same HTTP server. The tests use RxJS virtual time. No actual inference performance claims are made.
