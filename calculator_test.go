package calculator

import (
	"context"
	"fmt"
	"testing"
)

func TestFuncComputeStep_Execute(t *testing.T) {
	engine := NewQueryEngine()
	err := engine.RegisterQuery(QueryDefinition{
		Name: "math",
		GenerateCacheKey: func(pCtx *PipelineContext) error {
			pCtx.CacheKey = "math"
			return nil
		},
		Fetchers: []DataFetcher{
			queryAB(1, 2),
		},
		ComputeSteps: []ComputeStep{
			addAB(),
			doubleResult(),
		},
		CacheStorers: []CacheStorer{
			store(),
		},
		FinalResultKey: "total",
	})

	if err != nil {
		t.Fatalf("QueryEngine.RegisterQuery() error = %v", err)
	}

	result, err := engine.Execute(context.Background(), "math", map[string]any{})
	if err != nil {
		t.Fatalf("QueryEngine.Execute() error = %v", err)
	}
	t.Logf("QueryEngine.Execute() result = %v", result)
}

func queryAB(a, b int) FuncDataFetcher {
	return func(pCtx *PipelineContext) error {
		pCtx.RawData["a"] = a
		pCtx.RawData["b"] = b
		return nil
	}
}

func addAB() FuncComputeStep {
	return func(pCtx *PipelineContext) error {
		a := pCtx.RawData["a"].(int)
		b := pCtx.RawData["b"].(int)
		pCtx.ComputedData["result"] = a + b
		return nil
	}
}

func doubleResult() FuncComputeStep {
	return func(pCtx *PipelineContext) error {
		result := pCtx.ComputedData["result"].(int)
		pCtx.ComputedData["total"] = result * 2
		return nil
	}
}

func cache() FuncCacheChecker {
	return func(pCtx *PipelineContext) error {
		pCtx.Result = 250
		pCtx.cacheHit = true
		return nil
	}
}

func store() FuncCacheStorer {
	return func(pCtx *PipelineContext) error {
		fmt.Println("store")
		return nil
	}
}

func TestFuncCacheStorer_StoreCache(t *testing.T) {
	engine := NewQueryEngine()
	err := engine.RegisterQuery(QueryDefinition{
		Name: "math",
		GenerateCacheKey: func(pCtx *PipelineContext) error {
			pCtx.CacheKey = "math"
			return nil
		},
		Fetchers: []DataFetcher{
			queryAB(1, 2),
		},
		CacheCheckers: []CacheChecker{
			cache(),
		},
		ComputeSteps: []ComputeStep{
			addAB(),
			doubleResult(),
		},
		FinalResultKey: "total",
	})

	if err != nil {
		t.Fatalf("QueryEngine.RegisterQuery() error = %v", err)
	}

	result, err := engine.Execute(context.Background(), "math", map[string]any{})
	if err != nil {
		t.Fatalf("QueryEngine.Execute() error = %v", err)
	}
	t.Logf("QueryEngine.Execute() result = %v", result)
}
