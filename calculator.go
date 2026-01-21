package calculator

import (
	"context"
	"errors"
	"fmt"
)

// QueryEngine is a general-purpose tool for managing data fetching and computation pipelines.
type QueryEngine interface {
	// RegisterQuery registers a query definition.
	RegisterQuery(definition QueryDefinition) error

	// Execute executes the query.
	Execute(ctx context.Context, queryName string, params map[string]any) (any, error)
}

// queryEngine implements the QueryEngine interface.
type queryEngine struct {
	queries map[string]QueryDefinition
}

// NewQueryEngine creates a new application-agnostic engine.
func NewQueryEngine() QueryEngine {
	return &queryEngine{
		queries: make(map[string]QueryDefinition),
	}
}

func (qe *queryEngine) RegisterQuery(definition QueryDefinition) error {
	if definition.Name == "" {
		return fmt.Errorf("QueryEngine: Registration failed, Name cannot be empty")
	}
	if _, exists := qe.queries[definition.Name]; exists {
		return fmt.Errorf("QueryEngine: Query named '%s' is already registered", definition.Name)
	}
	qe.queries[definition.Name] = definition
	return nil
}

// Execute handles the complete execution flow of a generic query.
func (qe *queryEngine) Execute(ctx context.Context, queryName string, params map[string]any) (any, error) {
	query, ok := qe.queries[queryName]
	if !ok {
		return nil, fmt.Errorf("QueryEngine: No query named '%s' registered", queryName)
	}

	pCtx := NewPipelineContext(ctx, params)

	// 1. Generate Cache Key (for identification/logging)
	if query.GenerateCacheKey != nil {
		if err := query.GenerateCacheKey(pCtx); err != nil {
			pCtx.AddError(fmt.Errorf("failed to generate cache key: %w", err))
		}
	}

	// 2. Execute all Data Fetchers (Fill RawData)
	for i, fetcher := range query.Fetchers {
		if err := fetcher.FetchData(pCtx); err != nil {
			// Error handling strategy: Collect errors and continue (if business allows)
			pCtx.AddError(fmt.Errorf("data fetching step #%d failed: %w", i+1, err))
		}
	}

	for i, checker := range query.CacheCheckers {
		if err := checker.CheckCache(pCtx); err != nil {
			pCtx.AddError(fmt.Errorf("cache check step #%d failed: %w", i+1, err))
			continue // Continue to next checker on error
		}
		if pCtx.IsCacheHit() {
			// Cache hit, return result directly (skip subsequent steps)
			return pCtx.Result, nil
		}
	}

	// 3. Execute all Compute Steps (Fill ComputedData)
	for i, step := range query.ComputeSteps {
		if pCtx.IsCacheHit() {
			// Early exit
			return pCtx.Result, nil
		}
		if err := step.Execute(pCtx); err != nil {
			pCtx.AddError(fmt.Errorf("computation step #%d failed: %w", i+1, err))
		}
	}

	// 4. Check for any errors
	if len(pCtx.Errors) > 0 {
		return nil, fmt.Errorf("query '%s' execution encountered %d errors: %v", query.Name, len(pCtx.Errors), pCtx.Errors)
	}

	if pCtx.IsCacheHit() {
		return pCtx.Result, nil
	}

	// 5. Set Final Result
	if query.FinalResultKey != "" {
		if finalResult, ok := pCtx.ComputedData[query.FinalResultKey]; ok {
			pCtx.Result = finalResult
		} else {
			return nil, fmt.Errorf("final result key '%s' not found in ComputedData", query.FinalResultKey)
		}
	} else if len(query.ComputeSteps) == 0 && len(pCtx.RawData) == 1 {
		// If no compute steps and only one raw data item, return it by default
		for _, v := range pCtx.RawData {
			pCtx.Result = v
		}
	}

	// 6. Return Result
	if pCtx.Result == nil {
		return nil, errors.New("no calculation result")
	}

	// 6. Execute Cache Storers (Optional, only if cache miss)
	for i, storer := range query.CacheStorers {
		if err := storer.StoreCache(pCtx); err != nil {
			pCtx.AddError(fmt.Errorf("cache storage step #%d failed: %w", i+1, err))
		}
	}

	return pCtx.Result, nil
}
