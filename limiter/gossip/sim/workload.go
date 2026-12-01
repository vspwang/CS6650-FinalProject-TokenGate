package sim

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/vspwang/CS6650-FinalProject-TokenGate/limiter/gossip/core"
)

const (
	MedianInput       = 262
	InputSigma        = 1.0
	MaxInput          = 8000
	MedianOutput      = 36
	OutputSigma       = 1.5
	UnderEstimateRate = 0.05

	TraceP90Input = 1824
	TraceP99Input = 3389
	traceZ90      = 1.2815515655446004
	traceZ99      = 2.3263478740408408
)

type PromptModel int

const (
	PromptLognormal PromptModel = iota
	PromptTrace
)

type Request struct {
	ID       int
	Tenant   string
	At       time.Duration
	Reserved core.Milli
	Actual   core.Milli
	Service  time.Duration
}

type WorkloadOptions struct {
	Seed         uint64
	Tenants      []core.Tenant
	Load         float64
	Duration     time.Duration
	PromptMedian int64
	PromptModel  PromptModel
}

func lognormal(r *rand.Rand, median, sigma float64, lo, hi int64) int64 {
	v := int64(math.Round(median * math.Exp(sigma*r.NormFloat64())))
	return min(max(v, lo), hi)
}

func traceInput(z float64) int64 {
	p50, p90, p99 := math.Log(MedianInput), math.Log(TraceP90Input), math.Log(TraceP99Input)
	var ln float64
	switch {
	case z <= 0:
		ln = p50 + InputSigma*z
	case z <= traceZ90:
		ln = p50 + (p90-p50)/traceZ90*z
	default:
		ln = p90 + (p99-p90)/(traceZ99-traceZ90)*(z-traceZ90)
	}
	return min(max(int64(math.Round(math.Exp(ln))), 1), MaxInput)
}

var traceMeanInput = sync.OnceValue(func() float64 {
	const lo, hi, steps = -10.0, 10.0, 200_000
	step := (hi - lo) / steps
	sum := 0.0
	for i := 0; i < steps; i++ {
		z := lo + (float64(i)+0.5)*step
		sum += float64(traceInput(z)) * math.Exp(-z*z/2)
	}
	return sum * step / math.Sqrt(2*math.Pi)
})

func promptInput(r *rand.Rand, m PromptModel, median float64) int64 {
	if m == PromptTrace {
		return traceInput(r.NormFloat64())
	}
	return lognormal(r, median, InputSigma, 1, MaxInput)
}

func MeanInput() float64 {
	return meanInput(MedianInput)
}

func meanInput(median float64) float64 {
	return median * math.Exp(InputSigma*InputSigma/2)
}

func ServiceTime(inputTokens, outputTokens int64) time.Duration {
	ttft := 11.3*float64(time.Millisecond) + 0.335*float64(time.Millisecond)*float64(inputTokens)
	return time.Duration(ttft + float64(outputTokens)/87.5*float64(time.Second))
}

func maxTokens(t core.Tenant) int64 {
	if t.MaxTokens > 0 {
		return t.MaxTokens
	}
	return core.DefaultMaxTokens
}

func Workload(o WorkloadOptions) []Request {
	var out []Request
	median := float64(MedianInput)
	if o.PromptMedian > 0 {
		median = float64(o.PromptMedian)
	}
	mean := meanInput(median)
	if o.PromptModel == PromptTrace {
		mean = traceMeanInput()
	}
	for i, t := range o.Tenants {
		r := rand.New(rand.NewPCG(o.Seed, uint64(i)+1))
		mt := maxTokens(t)
		perMinute := o.Load * float64(t.TPM) / (mean + float64(mt))
		if perMinute <= 0 {
			continue
		}
		meanGap := float64(time.Minute) / perMinute
		at := time.Duration(r.ExpFloat64() * meanGap)
		for at < o.Duration {
			input := promptInput(r, o.PromptModel, median)
			output := lognormal(r, MedianOutput, OutputSigma, 1, mt)
			actualInput := input
			if r.Float64() < UnderEstimateRate {
				actualInput += input/10 + 1
			}
			out = append(out, Request{
				Tenant:   t.ID,
				At:       at,
				Reserved: core.Tokens(input + mt),
				Actual:   core.Tokens(actualInput + output),
				Service:  ServiceTime(actualInput, output),
			})
			at += time.Duration(r.ExpFloat64() * meanGap)
		}
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].At < out[b].At })
	for i := range out {
		out[i].ID = i
	}
	return out
}
