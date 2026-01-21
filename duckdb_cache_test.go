package calculator

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/marcboeker/go-duckdb"
)

// TestDuckDBGlue_AsCache 演示场景三：将 DuckDB 作为计算缓存层
// 第一次运行：执行耗时计算 -> 存入 DuckDB
// 第二次运行：发现表存在 -> 直接查询 -> 跳过计算
func TestDuckDBGlue_AsCache(t *testing.T) {
	// 1. 初始化持久化的 DuckDB (为了测试方便，这里依然用内存，但在同一个 Test 函数内复用连接)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("Failed to open duckdb: %v", err)
	}
	defer db.Close()

	glue := NewDuckDBGlue(db)
	engine := NewQueryEngine()

	// 模拟一个“耗时计算”计数器，验证它是否被跳过
	calculationCount := 0

	// 定义查询逻辑
	queryDef := QueryDefinition{
		Name: "heavy_task",

		// 1. 缓存检查器
		CacheCheckers: []CacheChecker{
			FuncCacheChecker(func(pCtx *PipelineContext) error {
				// 检查 DuckDB 中是否已经有了结果表
				exists, err := glue.TableExists(pCtx.Ctx, "cached_result")
				if err != nil {
					return err
				}

				if exists {
					t.Log("[Cache] Hit! Table 'cached_result' found.")

					// 命中缓存：直接查询并返回
					// 注意：这里我们手动执行 SQL 并设置 Result，然后标记 cacheHit
					// 这样引擎就会跳过后续的 Fetchers 和 ComputeSteps
					step := glue.SQLQueryStep("SELECT * FROM cached_result", "final")
					if err := step.Execute(pCtx); err != nil {
						return err
					}

					pCtx.Result = pCtx.ComputedData["final"]
					pCtx.SetCacheHit(true)
				} else {
					t.Log("[Cache] Miss. Table 'cached_result' not found.")
				}
				return nil
			}),
		},

		// 2. 数据获取 (仅在缓存未命中时执行)
		Fetchers: []DataFetcher{
			FuncDataFetcher(func(pCtx *PipelineContext) error {
				// 模拟耗时操作
				calculationCount++
				t.Logf(">>> Executing Heavy Fetching... (Count: %d)", calculationCount)

				data := []struct{ Val int }{{100}, {200}}
				pCtx.RawData["raw_data"] = data
				return nil
			}),
		},

		// 3. 计算步骤 (仅在缓存未命中时执行)
		ComputeSteps: []ComputeStep{
			// 将计算结果写入 DuckDB，既是结果也是缓存
			glue.RegisterTableStep("raw_data", "cached_result"),

			// 为了统一，我们还是查出来作为结果
			glue.SQLQueryStep("SELECT * FROM cached_result", "final"),
		},

		FinalResultKey: "final",
	}

	if err := engine.RegisterQuery(queryDef); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// --- 第一次运行 (Cache Miss) ---
	t.Log("--- Run 1 ---")
	res1, err := engine.Execute(context.Background(), "heavy_task", nil)
	if err != nil {
		t.Fatalf("Run 1 failed: %v", err)
	}
	if calculationCount != 1 {
		t.Errorf("Run 1 should execute calculation, but count is %d", calculationCount)
	}
	rows1 := res1.([]map[string]any)
	if len(rows1) != 2 {
		t.Errorf("Run 1 result count error")
	}

	// --- 第二次运行 (Cache Hit) ---
	t.Log("--- Run 2 ---")
	res2, err := engine.Execute(context.Background(), "heavy_task", nil)
	if err != nil {
		t.Fatalf("Run 2 failed: %v", err)
	}

	// 关键断言：calculationCount 应该依然是 1，说明 fetcher 没有被执行
	if calculationCount != 1 {
		t.Errorf("Run 2 should SKIP calculation, but count is %d", calculationCount)
	}

	rows2 := res2.([]map[string]any)
	if len(rows2) != 2 {
		t.Errorf("Run 2 result count error")
	}

	// 验证结果一致性
	val1 := fmt.Sprintf("%v", rows1[0]["Val"])
	val2 := fmt.Sprintf("%v", rows2[0]["Val"])
	if val1 != val2 {
		t.Errorf("Result mismatch: %v vs %v", val1, val2)
	}
}
