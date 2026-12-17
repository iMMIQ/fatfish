package market

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Candle is a single OHLCV bar used across quotes, charts, and trading indicators.
type Candle struct {
	Label                          string
	Open, High, Low, Close, Volume float64
}

// TechMetrics holds structured quantitative indicators derived from daily/weekly K-lines.
type TechMetrics struct {
	Bars        int
	Ret5        float64
	Ret20       float64
	Ret60       float64
	RetPeriod   float64
	MA5         float64
	MA20        float64
	MA60        float64
	DistMA20Pct float64
	RSI14       float64
	MaxDDPct    float64
	AnnVol20Pct float64
	VolRatio5   float64
	ATR14Pct    float64
}

// MeanSlice returns the arithmetic mean of xs (0 if empty).
func MeanSlice(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var s float64
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

// SampleStdev returns the sample standard deviation of xs (0 if len < 2).
func SampleStdev(xs []float64) float64 {
	if len(xs) < 2 {
		return 0
	}
	m, sum := MeanSlice(xs), 0.0
	for _, x := range xs {
		sum += (x - m) * (x - m)
	}
	return math.Sqrt(sum / float64(len(xs)-1))
}

// CalcWilderRSI computes Wilder's smoothed RSI for period.
func CalcWilderRSI(prices []float64, period int) float64 {
	if len(prices) <= period || period <= 0 {
		return math.NaN()
	}
	var avgGain, avgLoss float64
	p := float64(period)
	for i := 1; i < len(prices); i++ {
		d := prices[i] - prices[i-1]
		g, l := max(d, 0.0), max(-d, 0.0)
		if i <= period {
			avgGain, avgLoss = avgGain+g, avgLoss+l
			if i == period {
				avgGain, avgLoss = avgGain/p, avgLoss/p
			}
		} else {
			avgGain, avgLoss = (avgGain*(p-1)+g)/p, (avgLoss*(p-1)+l)/p
		}
	}
	if avgLoss == 0 {
		return 100.0
	}
	return 100.0 - 100.0/(1.0+avgGain/avgLoss)
}

// ComputeTechMetrics extracts structured moving averages, returns, RSI14, drawdown, volatility, ATR, and volume ratio.
func ComputeTechMetrics(candles []Candle) TechMetrics {
	n := len(candles)
	m := TechMetrics{Bars: n, RSI14: math.NaN()}
	if n < 2 {
		return m
	}
	closes, peak, maxDD := make([]float64, n), candles[0].Close, 0.0
	for i, cd := range candles {
		closes[i] = cd.Close
		if peak = max(peak, cd.Close); peak > 0 {
			maxDD = max(maxDD, (peak-cd.Close)/peak)
		}
	}
	last := closes[n-1]
	m.MaxDDPct = maxDD * 100
	if n > 2 && closes[0] > 0 {
		m.RetPeriod = (last/closes[0] - 1) * 100
	}
	if n > 5 && closes[n-6] > 0 {
		m.Ret5 = (last/closes[n-6] - 1) * 100
	}
	if n > 20 && closes[n-21] > 0 {
		m.Ret20 = (last/closes[n-21] - 1) * 100
	}
	if n > 60 && closes[n-61] > 0 {
		m.Ret60 = (last/closes[n-61] - 1) * 100
	}
	if n >= 5 {
		m.MA5 = MeanSlice(closes[n-5:])
	}
	if n >= 20 {
		m.MA20 = MeanSlice(closes[n-20:])
		if m.MA20 > 0 {
			m.DistMA20Pct = (last/m.MA20 - 1) * 100
		}
	}
	if n >= 60 {
		m.MA60 = MeanSlice(closes[n-60:])
	}
	m.RSI14 = CalcWilderRSI(closes, 14)
	if n >= 21 {
		var lr []float64
		for i := n - 20; i < n; i++ {
			if closes[i-1] > 0 && closes[i] > 0 {
				lr = append(lr, math.Log(closes[i]/closes[i-1]))
			}
		}
		if len(lr) >= 5 {
			m.AnnVol20Pct = SampleStdev(lr) * math.Sqrt(252) * 100
		}
	}
	if n >= 6 && candles[n-1].Volume > 0 {
		var sum float64
		for _, cd := range candles[n-6 : n-1] {
			sum += cd.Volume
		}
		if sum > 0 {
			m.VolRatio5 = candles[n-1].Volume / (sum / 5)
		}
	}
	if n >= 15 && last > 0 {
		var trSum float64
		for i := n - 14; i < n; i++ {
			prevC := candles[i-1].Close
			tr := max(candles[i].High-candles[i].Low, max(math.Abs(candles[i].High-prevC), math.Abs(candles[i].Low-prevC)))
			trSum += tr
		}
		m.ATR14Pct = (trSum / 14.0) / last * 100
	}
	return m
}

// ComputeTechSummary formats a compact quantitative indicator string for LLM tools and trading briefs.
func ComputeTechSummary(candles []Candle) string {
	n := len(candles)
	if n < 2 {
		return ""
	}
	closes, peak, maxDD := make([]float64, n), candles[0].Close, 0.0
	for i, cd := range candles {
		closes[i] = cd.Close
		if peak = max(peak, cd.Close); peak > 0 {
			maxDD = max(maxDD, (peak-cd.Close)/peak)
		}
	}
	last := closes[n-1]
	var parts, mas []string
	var ma20 float64
	for _, w := range [3]int{5, 20, 60} {
		if n > w && closes[n-1-w] > 0 {
			parts = append(parts, fmt.Sprintf("%d期:%+.2f%%", w, (last/closes[n-1-w]-1)*100))
		}
		if n >= w {
			m := MeanSlice(closes[n-w:])
			mas = append(mas, fmt.Sprintf("MA%d=%s", w, FormatNum(m)))
			if w == 20 {
				ma20 = m
			}
		}
	}
	if n > 2 && closes[0] > 0 {
		parts = append(parts, fmt.Sprintf("区间(%d期):%+.2f%%", n, (last/closes[0]-1)*100))
	}
	parts = append(parts, mas...)
	if ma20 > 0 {
		parts = append(parts, fmt.Sprintf("偏离MA20:%+.1f%%", (last/ma20-1)*100))
	}
	if rsi := CalcWilderRSI(closes, 14); !math.IsNaN(rsi) {
		parts = append(parts, fmt.Sprintf("RSI14=%.1f%s", rsi, pick(rsi >= 70, "(超买)", pick(rsi <= 30, "(超卖)", ""))))
	}
	parts = append(parts, fmt.Sprintf("区间最大回撤:%.1f%%", maxDD*100))
	if n >= 21 {
		var lr []float64
		for i := n - 20; i < n; i++ {
			if closes[i-1] > 0 && closes[i] > 0 {
				lr = append(lr, math.Log(closes[i]/closes[i-1]))
			}
		}
		if len(lr) >= 5 {
			parts = append(parts, fmt.Sprintf("20日年化波动:%.1f%%", SampleStdev(lr)*math.Sqrt(252)*100))
		}
	}
	if n >= 6 && candles[n-1].Volume > 0 {
		var sum float64
		for _, cd := range candles[n-6 : n-1] {
			sum += cd.Volume
		}
		if sum > 0 {
			parts = append(parts, fmt.Sprintf("量比(5日):%.2fx", candles[n-1].Volume/(sum/5)))
		}
	}
	return strings.Join(parts, " | ")
}

// FormatCompactVol formats volume numbers using CN 万/亿 suffixes.
func FormatCompactVol(v float64) string {
	if av := math.Abs(v); av >= 1e8 {
		return fmt.Sprintf("%.1f亿", v/1e8)
	} else if av >= 1e4 {
		return fmt.Sprintf("%.1f万", v/1e4)
	}
	return fmt.Sprintf("%.0f", v)
}

// FormatNum formats prices and numeric chart labels compactly.
func FormatNum(v float64) string {
	av := math.Abs(v)
	for _, r := range [4]struct {
		lim, div float64
		f        string
	}{{1e9, 1e9, "%.2fB"}, {1e6, 1e6, "%.2fM"}, {1e4, 1, "%.0f"}, {1e3, 1, "%.1f"}} {
		if av >= r.lim {
			return fmt.Sprintf(r.f, v/r.div)
		}
	}
	if v == 0 {
		return "0"
	}
	return fmt.Sprintf(pick(av >= 10, pick(av == math.Trunc(av), "%.0f", "%.2f"), pick(av < 0.01, "%.5f", pick(av < 1, "%.4f", "%.3f"))), v)
}

// FormatCNScale formats monetary totals using 万/亿/万亿 suffixes.
func FormatCNScale(v float64, prefix, suffix string) string {
	if v >= 1e12 {
		return fmt.Sprintf("%s%.2f万亿%s", prefix, v/1e12, suffix)
	} else if v >= 1e8 {
		return fmt.Sprintf("%s%.2f亿%s", prefix, v/1e8, suffix)
	} else if v >= 1e4 {
		return fmt.Sprintf("%s%.1f万%s", prefix, v/1e4, suffix)
	}
	return ""
}

// FormatMktCapYi formats raw 亿-denominated market cap values, promoting >=10000亿 to 万亿.
func FormatMktCapYi(raw, prefix, suffix string) string {
	clean := CleanNonZero(raw)
	if clean == "" {
		return ""
	}
	v := ParseFloatSafe(clean)
	if v <= 0 {
		return ""
	}
	if v >= 1e4 {
		return fmt.Sprintf("%s%.2f万亿%s", prefix, v/1e4, suffix)
	}
	return fmt.Sprintf("%s%s亿%s", prefix, strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.1f", v), "0"), "."), suffix)
}

// CleanNonZero trims s and returns "" for empty or zero placeholder strings.
func CleanNonZero(s string) string {
	s = strings.TrimSpace(s)
	return pick(slices.Contains([]string{"", "-", "0", "0.00", "0.0"}, s), "", s)
}

// ParseFloatSafe parses s into a finite float64 (0 on error/NaN/Inf).
func ParseFloatSafe(s string) float64 {
	v, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return finiteOrZero(v)
}

func finiteOrZero(v float64) float64 { return pick(math.IsNaN(v) || math.IsInf(v, 0), 0, v) }
func pick[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}
