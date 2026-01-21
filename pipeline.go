package calculator

import "context"

// PipelineContext acts as the data bus throughout the entire pipeline.
// It contains only the data and state required for the flow, without application-layer dependencies.
type PipelineContext struct {
	Ctx          context.Context
	Params       map[string]any // Input parameters (e.g., owner, year)
	CacheKey     string         // Reserved for debugging or future extension
	RawData      map[string]any // Stores raw data provided by DataFetchers
	ComputedData map[string]any // Stores intermediate and final results produced by ComputeSteps
	Result       any            // Final result (mapped from ComputedData)
	Errors       []error        // Collection of errors occurred

	LastUpdate int64 // Timestamp of the last data update (for caching)
	cacheHit   bool  // Flag indicating cache hit (process terminates if true)
}

func NewPipelineContext(ctx context.Context, params map[string]any) *PipelineContext {
	return &PipelineContext{
		Ctx:          ctx,
		Params:       params,
		RawData:      make(map[string]any),
		ComputedData: make(map[string]any),
		Errors:       make([]error, 0),
	}
}

// AddError collects an error that occurred during a step.
func (pCtx *PipelineContext) AddError(err error) {
	pCtx.Errors = append(pCtx.Errors, err)
}

// SetLastUpdate updates the last update timestamp (retains the maximum timestamp).
func (pCtx *PipelineContext) SetLastUpdate(ts int64) {
	if ts > pCtx.LastUpdate {
		pCtx.LastUpdate = ts
	}
}

// IsCacheHit checks if cache was hit.
func (pCtx *PipelineContext) IsCacheHit() bool {
	return pCtx.cacheHit
}

// SetCacheHit sets the cache hit status.
func (pCtx *PipelineContext) SetCacheHit(hit bool) {
	pCtx.cacheHit = hit
}
