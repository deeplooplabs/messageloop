package topics

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// topicOfLen builds a grammar-valid topic of exactly n bytes (n >= 1):
// prefix segments of 63 chars (64 bytes each incl. the delimiter) and a
// final segment absorbing the remainder (1-64 chars). n <= 64 is a single
// segment.
func topicOfLen(n int) string {
	if n <= 0 {
		return ""
	}
	if n <= 64 {
		return strings.Repeat("a", n)
	}
	k := (n - 1) / 64 // number of full 63-char prefix segments
	rest := n - 64*k  // final segment length, in [1, 64]
	segs := make([]string, k+1)
	for i := 0; i < k; i++ {
		segs[i] = strings.Repeat("a", 63)
	}
	segs[k] = strings.Repeat("a", rest)
	return strings.Join(segs, ".")
}

// TestValidateTopic_Grammar pins the finalized channel grammar (PRR-05,
// D10-A): every segment is a complete "*" wildcard, a complete "**" final
// wildcard, or 1-64 bytes from [A-Za-z0-9_-]; the whole string is bounded at
// 255 bytes. Embedded wildcards ("a*b") are no longer legal.
func TestValidateTopic_Grammar(t *testing.T) {
	assert := assert.New(t)

	seg64 := strings.Repeat("a", 64)
	seg65 := strings.Repeat("a", 65)

	for _, topic := range []string{
		"a",           // single literal segment
		"a.b-c_d",     // dash and underscore are legal segment characters
		"A9_x-y.Z:01", // ":" splits segments; mixed case and digits
		"*",           // bare single-star wildcard
		"a.*",         // single-star as a complete segment
		"a.**",        // multi-wildcard as the final segment
		"**",          // bare multi-wildcard
		seg64,         // 64 bytes is the segment cap
		topicOfLen(255),
	} {
		assert.NoError(ValidateTopic(topic), topic)
	}

	// The 255/256 boundary is on the whole string, not per segment.
	assert.NoError(ValidateTopic(topicOfLen(255)))
	assert.Error(ValidateTopic(topicOfLen(256)), "one byte over the total bound")

	for _, topic := range []string{
		"",
		"a.",            // explicit empty segment (trailing)
		".a",            // explicit empty segment (leading)
		"a..b",          // explicit empty segment (middle)
		"a*b",           // embedded single star: no literal-match semantics anymore
		"a**b",          // embedded multi wildcard
		"a.**.b",        // "**" outside the final segment
		"**.a",          // "**" outside the final segment
		"a/b",           // "/" is not a segment character
		"a b",           // space is not a segment character
		"room1.<tag>",   // "<" and ">" are not segment characters
		"a.**/x",        // "/" in a segment also embeds the "**" outside the final segment
		"a.**.b/x",      // likewise, with "**" outside the final segment
		seg65,           // 65-byte segment is over the cap
		topicOfLen(256), // 256 bytes total
	} {
		assert.Error(ValidateTopic(topic), topic)
	}
}

// TestValidateChannel_Grammar pins the namespaced combination of the
// finalized grammar: the namespace syntax is unchanged, the topic part must
// satisfy the ValidateTopic grammar, and the 255-byte bound applies to the
// whole channel string (each entry point gates its own input).
func TestValidateChannel_Grammar(t *testing.T) {
	assert := assert.New(t)

	seg64 := strings.Repeat("b", 64)
	seg65 := strings.Repeat("b", 65)

	for _, ch := range []string{
		"acme:chat",
		"acme:chat.room1",
		"acme:*",
		"acme:a.*",
		"acme:a.**",
		"acme:a.b-c_d",
		"acme:" + seg64,           // 64-byte segment under the namespace prefix
		"acme:" + topicOfLen(250), // whole channel is exactly 255 bytes
	} {
		assert.NoError(ValidateChannel(ch), ch)
	}

	// The whole-channel bound: 255 bytes pass, 256 fail.
	assert.Len("acme:"+topicOfLen(250), 255)
	assert.NoError(ValidateChannel("acme:" + topicOfLen(250)))
	assert.Len("acme:"+topicOfLen(251), 256)
	assert.Error(ValidateChannel("acme:"+topicOfLen(251)), "one byte over the whole-channel bound")

	for _, ch := range []string{
		"acme:a*b",      // embedded wildcard in the topic part
		"acme:a/b",      // "/" is not a segment character
		"acme:a..b",     // empty segment
		"acme:a.**.b",   // "**" outside the final segment
		"acme:" + seg65, // 65-byte segment
		"ACME:chat",     // namespace syntax is unchanged: uppercase rejected
	} {
		assert.Error(ValidateChannel(ch), ch)
	}
}
