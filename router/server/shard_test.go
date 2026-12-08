package server

import (
	"testing"

	"github.com/pg-sharding/spqr/pkg/config"
	mockpool "github.com/pg-sharding/spqr/pkg/mock/pool"
	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestDataPending_NilShard(t *testing.T) {
	srv := NewShardServer(nil)

	assert.False(t, srv.DataPending())
}

func TestDataPending_NilShardHost(t *testing.T) {
	srv := NewShardServer(nil)
	var sh shard.ShardHostInstance
	srv.shard.Store(&sh)

	assert.False(t, srv.DataPending())
}

func TestDataPending_WithShard(t *testing.T) {
	for _, tt := range []struct {
		name    string
		pending bool
	}{
		{name: "idle", pending: false},
		{name: "pending", pending: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockSh := mockshard.NewMockShardHostInstance(ctrl)
			mockSh.EXPECT().DataPending().Return(tt.pending)

			srv := NewShardServer(nil)
			var sh shard.ShardHostInstance = mockSh
			srv.shard.Store(&sh)

			assert.Equal(t, tt.pending, srv.DataPending())
		})
	}
}

func TestDataPending_AfterReset(t *testing.T) {
	ctrl := gomock.NewController(t)
	pool := mockpool.NewMockMultiShardTSAPool(ctrl)
	mockSh := mockshard.NewMockShardHostInstance(ctrl)
	pool.EXPECT().Put(mockSh).Return(nil)

	srv := NewShardServer(pool)
	var sh shard.ShardHostInstance = mockSh
	srv.shard.Store(&sh)

	require.NoError(t, srv.Reset())
	assert.False(t, srv.DataPending())
}

func TestDataPending_AfterUnroute(t *testing.T) {
	ctrl := gomock.NewController(t)
	pool := mockpool.NewMockMultiShardTSAPool(ctrl)
	mockSh := mockshard.NewMockShardHostInstance(ctrl)
	key := kr.ShardKey{Name: "sh1"}
	rule := &config.FrontendRule{}
	mockSh.EXPECT().SHKey().Return(key)
	mockSh.EXPECT().Sync().Return(int64(0))
	mockSh.EXPECT().Cleanup(rule).Return(nil)
	pool.EXPECT().Put(mockSh).Return(nil)

	srv := NewShardServer(pool)
	var sh shard.ShardHostInstance = mockSh
	srv.shard.Store(&sh)

	require.NoError(t, srv.UnRouteShard(key, rule))
	assert.False(t, srv.DataPending())
}

func TestName_NilShard(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	srv := NewShardServer(nil)

	assert.Equal(t, "", srv.Name())
}

func TestName_WithShard(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSh := mockshard.NewMockShardHostInstance(ctrl)
	mockSh.EXPECT().Name().Return("sh1")

	srv := NewShardServer(nil)
	var sh shard.ShardHostInstance = mockSh
	srv.shard.Store(&sh)

	assert.Equal(t, "sh1", srv.Name())
}
