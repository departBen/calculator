package calculator

import (
	"context"
	"database/sql"
	"testing"
	"time"

	_ "github.com/marcboeker/go-duckdb"
)

// SpotPrice Spot market price data (one point every 15 minutes)
type SpotPrice struct {
	Time  time.Time `db:"time"`
	Price float64   `db:"price"`
}

// TestDuckDBGlue_WindowFunctions demonstrates Scenario 2: Using DuckDB for complex window calculations.
// Core Value: Avoid writing complex slice traversal and state management in Go, handle Moving Average and Cumulative Sum directly with SQL.
func TestDuckDBGlue_WindowFunctions(t *testing.T) {
	// 1. Initialize
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("Failed to open duckdb: %v", err)
	}
	defer db.Close()

	glue := NewDuckDBGlue(db)
	engine := NewQueryEngine()

	// 2. Register Query
	err = engine.RegisterQuery(QueryDefinition{
		Name: "price_analysis",
		Fetchers: []DataFetcher{
			fetchSpotPrices(),
		},
		ComputeSteps: []ComputeStep{
			// A. Register Data
			glue.RegisterTableStep("spot_prices", "t_price"),

			// B. Execute Window Calculation SQL
			// Requirements:
			// 1. ma_1h: Moving average price of the past 1 hour (including current point, total 4 points)
			// 2. daily_cum_sum: Cumulative sum of price for the day (partitioned by date)
			glue.SQLQueryStep(`
				SELECT 
					time,
					price,
					
					-- 1. Moving Average: Current row + Previous 3 rows = 4 rows (1 hour)
					AVG(price) OVER (
						ORDER BY time 
						ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
					) as ma_1h,

					-- 2. Cumulative Sum: Partition by day, calculate cumulative value for the day
					SUM(price) OVER (
						PARTITION BY date_trunc('day', time)
						ORDER BY time
					) as daily_cum_sum

				FROM t_price
				ORDER BY time
			`, "analysis_result"),

			// C. Precision Fix (Optional, keeps results clean)
			glue.FixPrecision("analysis_result", "ma_1h", 2),
		},
		FinalResultKey: "analysis_result",
	})

	if err != nil {
		t.Fatalf("RegisterQuery failed: %v", err)
	}

	// 3. Execute
	result, err := engine.Execute(context.Background(), "price_analysis", nil)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	// 4. Verify Results
	rows := result.([]map[string]any)
	t.Logf("Total rows: %d", len(rows))

	// Print first 5 rows for observation
	for i, row := range rows {
		if i >= 5 {
			break
		}
		t.Logf("[%d] Time: %v | Price: %.2f | MA(1h): %.2f | DailySum: %.2f",
			i,
			row["time"], // Use %v directly to avoid type assertion failure (could be time.Time or string)
			row["price"],
			row["ma_1h"],
			row["daily_cum_sum"],
		)
	}

	// Verify Moving Average for the 4th point (index 3)
	// Data: 10, 20, 30, 40
	// MA = (10+20+30+40)/4 = 25.0
	row3 := rows[3]
	expectedMA := 25.0
	actualMA := row3["ma_1h"].(float64)
	if actualMA != expectedMA {
		t.Errorf("MA Calculation Error: expected %.2f, got %.2f", expectedMA, actualMA)
	}

	// Verify Cumulative Sum for the 2nd point (index 1)
	// CumSum = 10 + 20 = 30
	row1 := rows[1]
	expectedSum := 30.0
	actualSum := row1["daily_cum_sum"].(float64)
	if actualSum != expectedSum {
		t.Errorf("CumSum Calculation Error: expected %.2f, got %.2f", expectedSum, actualSum)
	}
}

// Mock Data Generator
func fetchSpotPrices() FuncDataFetcher {
	return func(pCtx *PipelineContext) error {
		baseTime := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		var data []SpotPrice

		// Generate 10 points of data, price simply increasing: 10, 20, 30...
		for i := 0; i < 10; i++ {
			data = append(data, SpotPrice{
				Time:  baseTime.Add(time.Duration(i*15) * time.Minute),
				Price: float64((i + 1) * 10),
			})
		}
		pCtx.RawData["spot_prices"] = data
		return nil
	}
}
