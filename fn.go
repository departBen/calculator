package calculator

// DataFetcher defines an atomic data fetching unit.
// Responsibility: Fetch data and store it in pCtx.RawData.
type DataFetcher interface {
	FetchData(pCtx *PipelineContext) error
}

// ComputeStep defines an atomic computation unit.
// Responsibility: Read data from RawData/ComputedData, compute result, and store it in pCtx.ComputedData.
type ComputeStep interface {
	Execute(pCtx *PipelineContext) error
}

// FuncDataFetcher is an adapter to allow the use of ordinary functions as DataFetchers.
type FuncDataFetcher func(pCtx *PipelineContext) error

func (f FuncDataFetcher) FetchData(pCtx *PipelineContext) error { return f(pCtx) }

// FuncComputeStep is an adapter to allow the use of ordinary functions as ComputeSteps.
type FuncComputeStep func(pCtx *PipelineContext) error

func (f FuncComputeStep) Execute(pCtx *PipelineContext) error { return f(pCtx) }

// CacheChecker defines the interface for cache checking steps.
// Responsibility: Try to get data from cache. If hit, set pCtx.Result and mark cache hit.
type CacheChecker interface {
	CheckCache(pCtx *PipelineContext) error
}

// CacheStorer defines the interface for cache storage steps.
// Responsibility: Store computation results in cache (only executed on cache miss).
type CacheStorer interface {
	StoreCache(pCtx *PipelineContext) error
}

// FuncCacheChecker is an adapter for cache checking functions.
type FuncCacheChecker func(pCtx *PipelineContext) error

func (f FuncCacheChecker) CheckCache(pCtx *PipelineContext) error { return f(pCtx) }

// FuncCacheStorer is an adapter for cache storage functions.
type FuncCacheStorer func(pCtx *PipelineContext) error

func (f FuncCacheStorer) StoreCache(pCtx *PipelineContext) error { return f(pCtx) }
