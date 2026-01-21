# Calculator Framework

这是一个通用的计算分析汇总框架，旨在解决复杂业务场景下的数据获取、依赖管理和计算流程编排问题。它特别适合电力交易、金融分析等需要处理多源异构数据和复杂公式计算的场景。

## 核心特性

*   **Pipeline 编排**: 将复杂的业务逻辑拆解为独立的 `DataFetcher` (数据获取) 和 `ComputeStep` (计算步骤)。
*   **上下文管理**: `PipelineContext` 自动管理数据流转，无需手动传递大量参数。
*   **DuckDB 集成 (可选)**: 内置 `DuckDBGlue`，可将内存中的 Go Slice 直接注册为 SQL 表，利用 SQL 强大的 `JOIN` 和 `Window Function` 能力处理数据。
*   **通用性**: 框架本身不包含业务逻辑，所有计算规则由用户自定义。

## 使用场景示例

### 场景一：多源数据“胶水” (The Glue)

当你的数据一部分来自数据库（如历史负荷），另一部分来自 Excel 配置（如人工调整系数），且时间粒度不一致（如小时 vs 天）时，使用 `DuckDBGlue` 可以轻松对齐。

```go
// 1. 定义 Fetchers 获取数据
fetchers := []DataFetcher{
    fetchHistoryLoad(),   // 获取 []HistoryLoad (按小时)
    fetchAdjustFactor(),  // 获取 []AdjustFactor (按天)
}

// 2. 使用 DuckDBGlue 进行关联
computeSteps := []ComputeStep{
    // 将 Go Slice 注册为 SQL 表
    glue.RegisterTableStep("history_data", "t_history"),
    glue.RegisterTableStep("factor_data", "t_factor"),

    // 使用 SQL 进行关联计算 (无需写复杂的 Go 循环)
    glue.SQLQueryStep(`
        SELECT 
            h.time,
            h.load_value * f.factor as predicted_load
        FROM t_history h
        LEFT JOIN t_factor f 
        ON date_trunc('day', h.time) = f.date
    `, "final_result"),
}
```

### 场景二：复杂窗口计算 (Time-Series Analysis)

在电力交易中，经常需要计算“过去 1 小时的移动平均价格”或“当日累计交易量”。

```go
glue.SQLQueryStep(`
    SELECT 
        time,
        price,
        -- 计算过去 1 小时 (4个点) 的移动平均
        AVG(price) OVER (
            ORDER BY time 
            ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
        ) as ma_1h
    FROM t_price
`, "analysis_result")
```

### 场景三：自定义业务逻辑

你完全可以编写纯 Go 代码来实现特定的业务规则，并将其插入到 Pipeline 中。

```go
// 自定义步骤：根据预测负荷计算风险等级
func calculateRiskLevel() FuncComputeStep {
    return func(pCtx *PipelineContext) error {
        // 从上一步获取结果
        loads := pCtx.ComputedData["predicted_load"].([]float64)
        
        // 执行业务逻辑
        var risk string
        if loads[0] > 1000 {
            risk = "HIGH"
        } else {
            risk = "LOW"
        }
        
        // 写入结果
        pCtx.ComputedData["risk_level"] = risk
        return nil
    }
}
```

## 代码示例

```go
// --- Fetcher 工厂示例 (捕获 app，执行查询) ---

```go
// --- Fetcher 工厂示例 (捕获 app，执行查询) ---

func fetcherMLPosTEP(app *stpCoreApp) FuncDataFetcher {
	return func(pCtx *PipelineContext) error {
		p := pCtx.Params
		// 在这里，app 提供了查询能力
		tep, err := app.rp.TradingEstimatedPowerRp.GetTradingEstimatedAnyWay(p["owner"].(int), p["year"].(int))
		if err != nil {
			return err
		}
		pCtx.RawData["tep"] = tep
		return nil
	}
}
```

```go
// --- ComputeStep 工厂示例 (捕获 app，执行计算) ---

// calcMLPos 是一个计算步骤，它使用 RawData 并将最终结果存入 ComputedData
func calcMLPos(app *stpCoreApp) FuncComputeStep {
	return func(pCtx *PipelineContext) error {
		// 1. 读取 RawData 中的依赖项
		tep := pCtx.RawData["tep"].(*entity.TradingEstimatedPower)
		annualData := pCtx.RawData["annualData"].(map[string]any)
		// ...

		// 2. 执行计算逻辑 (使用 app.formulaManager 等)
		overview := make(map[string]any)
		overview["annual_estimated_power"] = tep.EstimatePower
		// ... (其他计算逻辑) ...

		// 3. 将结果存入 ComputedData
		pCtx.ComputedData["overviewResult"] = overview
		return nil
	}
}
```

```go
// --- 多步骤计算示例 (依赖链) ---

// 计算步骤 1: 依赖 RawData，产生中间结果 C
func calcStep1_C(app *stpCoreApp) FuncComputeStep {
	return func(pCtx *PipelineContext) error {
		dataA := pCtx.RawData["dataA"].(float64)
		dataB := pCtx.RawData["dataB"].(map[string]any)
		
        // ... C = F(A, B) ...
		resultC := dataA * dataB["rate"].(float64) 
        
		// 存入 ComputedData，供下一步使用
		pCtx.ComputedData["resultC"] = resultC
		return nil
	}
}

// 计算步骤 2: 依赖 RawData 和 ComputedData 中的 C，产生最终结果 D
func calcStep2_D(app *stpCoreApp) FuncComputeStep {
	return func(pCtx *PipelineContext) error {
		dataB := pCtx.RawData["dataB"].(map[string]any)
		resultC := pCtx.ComputedData["resultC"].(float64) // <-- 依赖上一步的结果
        
        // ... D = G(B, C) ...
		finalResultD := resultC + dataB["offset"].(float64) 
        
		// 存入 ComputedData，键与 QueryDefinition.FinalResultKey 匹配
		pCtx.ComputedData["finalResultD"] = finalResultD
		return nil
	}
}
```
