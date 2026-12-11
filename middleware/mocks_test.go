package middleware_test

import (
	"context"

	"github.com/stretchr/testify/mock"
)

// mockLogger
type mockLogger struct {
	mock.Mock
}

func (m *mockLogger) Debug(context.Context, string, ...interface{}) {}
func (m *mockLogger) Info(context.Context, string, ...interface{})  {}
func (m *mockLogger) Warn(context.Context, string, ...interface{})  {}

func (m *mockLogger) Error(ctx context.Context, msg string, err error, kvs ...interface{}) {
	m.Called(ctx, msg, err, kvs)
}
