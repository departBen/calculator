package calculator

// QueryDefinition declaratively defines a complete query pipeline.
type QueryDefinition struct {
	Name string

	// GenerateCacheKey (Optional) Generates a cache key for the query.
	// Used for identification or logging, not strictly enforced by the engine for caching logic itself.
	GenerateCacheKey func(pCtx *PipelineContext) error

	CacheCheckers []CacheChecker

	// Fetchers registers data fetching methods.
	Fetchers []DataFetcher

	// ComputeSteps registers computation methods.
	// Executed sequentially to handle dependencies.
	ComputeSteps []ComputeStep

	// CacheStorers (Optional) executed only when cache miss occurs.
	CacheStorers []CacheStorer

	// FinalResultKey is the key in ComputedData to be used as the final result.
	// The engine will assign pCtx.ComputedData[FinalResultKey] to pCtx.Result.
	FinalResultKey string
}
