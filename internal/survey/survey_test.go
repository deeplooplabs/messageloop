package survey

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSurveyAskedCounter pins the PRR-07 asked aggregate: AddAsked counts the
// sessions that actually received the survey_request frame and Asked reports
// the total on this node.
func TestSurveyAskedCounter(t *testing.T) {
	assert := assert.New(t)
	s := NewSurvey("req-1", "ns:ch", nil, 0)
	assert.Equal(0, s.Asked(), "a fresh survey has asked nobody")
	s.AddAsked()
	s.AddAsked()
	assert.Equal(2, s.Asked())
}
