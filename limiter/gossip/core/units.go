package core

type Milli int64

const PerToken Milli = 1000

func Tokens(n int64) Milli {
	return Milli(n) * PerToken
}

func (m Milli) Tokens() float64 {
	return float64(m) / float64(PerToken)
}
