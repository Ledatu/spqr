//go:build linux

package pool

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/pg-sharding/spqr/pkg/config"
	mockinst "github.com/pg-sharding/spqr/pkg/mock/conn"
	mockshard "github.com/pg-sharding/spqr/pkg/mock/shard"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/shard"
	"github.com/pg-sharding/spqr/pkg/tsa"
	"go.uber.org/mock/gomock"
)

type checkoutFixture struct {
	ShardHostsPool
	queue      []shard.ShardHostInstance
	discarded  int
	discardErr error
	acquired   int
}

func (f *checkoutFixture) ConnectionHost(_ uint, _ kr.ShardKey, _ config.Host) (shard.ShardHostInstance, error) {
	s := f.queue[f.acquired]
	f.acquired++
	return s, nil
}
func (f *checkoutFixture) Discard(_ shard.ShardHostInstance) error {
	f.discarded++
	return f.discardErr
}

func TestDeadTLSCheckoutReacquiresBeforeCallback(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
	})
	tcp, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := tcp.Close(); err != nil {
			t.Error(err)
		}
	})
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	})
	closed, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	other, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := other.Close(); err != nil {
			t.Error(err)
		}
	})
	if err = closed.Close(); err != nil {
		t.Fatal(err)
	}
	for _, closeErr := range []error{nil, errors.New("failed to write TLS close notification")} {
		for _, attempts := range []int{1, 2} {
			t.Run(fmt.Sprintf("attempts=%d/close_error=%t", attempts, closeErr != nil), func(t *testing.T) {
				ctrl := gomock.NewController(t)
				makeShard := func(c net.Conn) *mockshard.MockShardHostInstance {
					i := mockinst.NewMockDBInstance(ctrl)
					i.EXPECT().Conn().Return(c).AnyTimes()
					s := mockshard.NewMockShardHostInstance(ctrl)
					s.EXPECT().Instance().Return(i).AnyTimes()
					return s
				}
				dead := makeShard(tls.Client(closed, &tls.Config{ServerName: "fixture"}))
				alive := makeShard(tls.Client(tcp, &tls.Config{ServerName: "fixture"}))
				f := &checkoutFixture{queue: []shard.ShardHostInstance{dead, alive}, discardErr: closeErr}
				p := &DBPool{pool: f, recheckTCP: true, AcquireRetryCount: attempts}
				calls := 0
				got := p.traverseHostsMatchCB(1, kr.ShardKey{Name: "primary"}, []config.Host{{Address: "primary:5432"}}, func(s shard.ShardHostInstance) bool {
					calls++
					if s != alive {
						t.Fatal("discarded socket reached callback")
					}
					return true
				}, tsa.TSA("read-only"))
				if f.discarded != 1 || f.acquired != attempts {
					t.Fatalf("acquired=%d discarded=%d", f.acquired, f.discarded)
				}
				if attempts == 1 && (got != nil || calls != 0) {
					t.Fatal("exhausted checkout returned dead socket")
				}
				if attempts == 2 && (got != alive || calls != 1) {
					t.Fatal("fresh TLS socket rejected")
				}
			})
		}
	}
}
