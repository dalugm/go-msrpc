package dcerpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/oiweiwei/go-msrpc/dcerpc"
	rpcerrors "github.com/oiweiwei/go-msrpc/dcerpc/errors"
	"github.com/oiweiwei/go-msrpc/midl/uuid"
	exporter "github.com/oiweiwei/go-msrpc/msrpc/dcom/iobjectexporter/v0"
	mgmt "github.com/oiweiwei/go-msrpc/msrpc/mgmt/mgmt/v1"
	"github.com/oiweiwei/go-msrpc/ndr"
)

type management struct {
	mgmt.UnimplementedManagementServer
}

func (management) InquireStats(context.Context, *mgmt.InquireStatsRequest) (*mgmt.InquireStatsResponse, error) {
	return &mgmt.InquireStatsResponse{Count: 1, Statistics: []uint32{23}}, nil
}

type objectExporter struct {
	exporter.UnimplementedObjectExporterServer
}

func (objectExporter) SimplePing(_ context.Context, r *exporter.SimplePingRequest) (*exporter.SimplePingResponse, error) {
	if r.SetID != 17 {
		return nil, fmt.Errorf("unexpected SETID %d", r.SetID)
	}
	return &exporter.SimplePingResponse{}, nil
}

func serverPresentation(t *testing.T) *dcerpc.ServerPresentation {
	t.Helper()
	s := new(dcerpc.ServerPresentation)
	if err := s.Register(mgmt.ManagementSyntaxV1_0, mgmt.NewManagementServerHandle(management{})); err != nil {
		t.Fatal(err)
	}
	if err := s.Register(exporter.ObjectExporterSyntaxV0_0, exporter.NewObjectExporterServerHandle(objectExporter{})); err != nil {
		t.Fatal(err)
	}
	return s
}

type pipeDialer struct{ conn net.Conn }

func (p *pipeDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	if p.conn == nil {
		return nil, errors.New("unexpected second dial")
	}
	c := p.conn
	p.conn = nil
	return c, nil
}

// The fixture only frames the five PDUs exchanged by the generated clients.
// net.Pipe keeps the test independent of system RPC endpoints and credentials.
func servePipe(ctx context.Context, conn net.Conn, s *dcerpc.ServerPresentation) error {
	for _, want := range []dcerpc.PacketType{
		dcerpc.PacketTypeBind, dcerpc.PacketTypeRequest, dcerpc.PacketTypeAlterContext,
		dcerpc.PacketTypeRequest, dcerpc.PacketTypeRequest,
	} {
		var raw [dcerpc.DefaultXmitSize]byte
		if _, err := io.ReadFull(conn, raw[:dcerpc.HeaderSize]); err != nil {
			return err
		}
		var h dcerpc.Header
		if err := h.ReadFrom(ctx, ndr.NDR20(raw[:dcerpc.HeaderSize])); err != nil {
			return err
		}
		if h.PacketType != want || h.AuthLength != 0 || int(h.FragLength) > len(raw) || h.FragLength < dcerpc.HeaderSize {
			return fmt.Errorf("unexpected fixture header %+v, want %v", h, want)
		}
		body := raw[dcerpc.HeaderSize:h.FragLength]
		if _, err := io.ReadFull(conn, body); err != nil {
			return err
		}
		r := ndr.NDR20(body, h.PacketDRep)
		var reply dcerpc.PDU
		var stub []byte
		if want == dcerpc.PacketTypeRequest {
			req := new(dcerpc.Request)
			if err := req.ReadFrom(ctx, r); err != nil {
				return err
			}
			op, err := s.Dispatch(ctx, req, h.PacketDRep, body[r.Offset():])
			if err != nil {
				return err
			}
			stub, err = ndr.MarshalResponse(op, h.PacketDRep)
			if err != nil {
				return err
			}
			reply = &dcerpc.Response{ContextID: req.ContextID, AllocHint: uint32(len(stub))}
		} else {
			var pdu dcerpc.PDU = new(dcerpc.Bind)
			if want == dcerpc.PacketTypeAlterContext {
				pdu = new(dcerpc.AlterContext)
			}
			if err := pdu.ReadFrom(ctx, r); err != nil {
				return err
			}
			results, err := s.Negotiate(pdu)
			if err != nil {
				return err
			}
			if want == dcerpc.PacketTypeBind {
				reply = &dcerpc.BindAck{MaxXmitFrag: dcerpc.DefaultXmitSize, MaxRecvFrag: dcerpc.DefaultXmitSize, AssocGroupID: 1, ResultList: results}
			} else {
				reply = &dcerpc.AlterContextResponse{ResultList: results}
			}
		}
		w := ndr.NDR20(nil, h.PacketDRep)
		if err := reply.WriteTo(ctx, w); err != nil {
			return err
		}
		h.PacketType = dcerpc.PDUToPacketType(reply)
		h.PacketFlags = dcerpc.PacketFlagFirstFrag | dcerpc.PacketFlagLastFrag
		h.FragLength = uint16(dcerpc.HeaderSize + len(w.Bytes()) + len(stub))
		out := ndr.NDR20(nil, h.PacketDRep)
		if err := h.WriteTo(ctx, out); err != nil {
			return err
		}
		if _, err := conn.Write(append(append(out.Bytes(), w.Bytes()...), stub...)); err != nil {
			return err
		}
	}
	return nil
}

func TestServerPresentationPipe(t *testing.T) {
	s := serverPresentation(t)
	client, peer := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	if err := client.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	done := make(chan error, 1)
	go func() {
		err := servePipe(ctx, peer, s)
		if err != nil {
			_ = peer.Close()
		}
		done <- err
	}()
	t.Cleanup(func() {
		_ = client.Close()
		_ = peer.Close()
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})
	conn, err := dcerpc.Dial(ctx, "ncacn_ip_tcp:127.0.0.1[12345]", dcerpc.WithDialer(&pipeDialer{client}), dcerpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	first, err := mgmt.NewManagementClient(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	checkFirst := func() {
		t.Helper()
		got, err := first.InquireStats(ctx, &mgmt.InquireStatsRequest{Count: 1})
		if err != nil || !slices.Equal(got.Statistics, []uint32{23}) {
			t.Fatalf("InquireStats: %v, %v", got, err)
		}
	}
	checkFirst()
	second, err := exporter.NewObjectExporterClient(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.SimplePing(ctx, &exporter.SimplePingRequest{SetID: 17}); err != nil {
		t.Fatal(err)
	}
	checkFirst()
}

func TestServerPresentationNegotiation(t *testing.T) {
	s := serverPresentation(t)
	offer := func(id uint16, syntax, transfer *dcerpc.SyntaxID) *dcerpc.Context {
		return &dcerpc.Context{ContextID: id, AbstractSyntax: syntax, TransferSyntaxes: []*dcerpc.SyntaxID{transfer}}
	}
	first := offer(0, mgmt.ManagementSyntaxV1_0, dcerpc.TransferNDRSyntaxV2_0)
	extra := offer(2, exporter.ObjectExporterSyntaxV0_0, dcerpc.TransferNDRSyntaxV2_0)
	dispatch := func(id uint16) error {
		_, err := s.Dispatch(t.Context(), &dcerpc.Request{ContextID: id, OpNum: 250}, ndr.DefaultDataRepresentation, nil)
		return err
	}
	if err := dispatch(0); !errors.Is(err, dcerpc.ErrNoPresentationContext) {
		t.Fatalf("unbound request: %v", err)
	}
	if _, err := s.Negotiate(&dcerpc.AlterContext{}); !errors.Is(err, rpcerrors.ProtocolError) {
		t.Fatalf("early alter: %v", err)
	}
	results, err := s.Negotiate(&dcerpc.Bind{ContextList: []*dcerpc.Context{
		first, offer(1, mgmt.ManagementSyntaxV1_0, dcerpc.TransferNDR64SyntaxV1_0),
		offer(2, dcerpc.TransferNDRSyntaxV2_0, dcerpc.TransferNDRSyntaxV2_0),
	}})
	if err != nil || len(results) != 3 || results[0].DefResult != dcerpc.Acceptance ||
		results[1].ProviderReason != dcerpc.ProposedTransferSyntaxesNotSupported ||
		results[2].ProviderReason != dcerpc.AbstractSyntaxNotSupported {
		t.Fatalf("bind results: %+v, %v", results, err)
	}
	if _, err := s.Negotiate(&dcerpc.Bind{}); !errors.Is(err, rpcerrors.ProtocolError) {
		t.Fatalf("second bind: %v", err)
	}
	if _, err := s.Negotiate(&dcerpc.AlterContext{ContextList: []*dcerpc.Context{
		extra, offer(0, exporter.ObjectExporterSyntaxV0_0, dcerpc.TransferNDRSyntaxV2_0),
	}}); !errors.Is(err, rpcerrors.ProtocolError) {
		t.Fatalf("reassigned context: %v", err)
	}
	if err := dispatch(2); !errors.Is(err, dcerpc.ErrNoPresentationContext) {
		t.Fatalf("partial alter: %v", err)
	}
	if _, err := s.Negotiate(&dcerpc.AlterContext{ContextList: []*dcerpc.Context{first, extra}}); err != nil {
		t.Fatal(err)
	}
	if err := dispatch(2); !errors.Is(err, rpcerrors.OperationRangeError) {
		t.Fatalf("unknown operation: %v", err)
	}
	if _, err := s.Dispatch(t.Context(), &dcerpc.Request{ObjectUUID: &uuid.UUID{TimeLow: 1}},
		ndr.DefaultDataRepresentation, nil); !errors.Is(err, dcerpc.ErrObjectUUIDMismatch) {
		t.Fatalf("object dispatch: %v", err)
	}
}

func TestServerPresentationLimit(t *testing.T) {
	s := new(dcerpc.ServerPresentation)
	if err := s.Register(mgmt.ManagementSyntaxV1_0, mgmt.NewManagementServerHandle(management{})); err != nil {
		t.Fatal(err)
	}
	var pdu dcerpc.PDU
	for start := 0; start < 4000; start += 200 {
		var contexts []*dcerpc.Context
		for offset := range 200 {
			contexts = append(contexts, &dcerpc.Context{
				ContextID: uint16(start + offset), AbstractSyntax: mgmt.ManagementSyntaxV1_0,
				TransferSyntaxes: []*dcerpc.SyntaxID{dcerpc.TransferNDRSyntaxV2_0},
			})
		}
		if start == 0 {
			pdu = &dcerpc.Bind{ContextList: contexts}
		} else {
			pdu = &dcerpc.AlterContext{ContextList: contexts}
		}
		if _, err := s.Negotiate(pdu); err != nil {
			t.Fatal(err)
		}
	}
	last := &dcerpc.Context{ContextID: 4000, AbstractSyntax: mgmt.ManagementSyntaxV1_0,
		TransferSyntaxes: []*dcerpc.SyntaxID{dcerpc.TransferNDRSyntaxV2_0}}
	if _, err := s.Negotiate(&dcerpc.AlterContext{ContextList: []*dcerpc.Context{last}}); !errors.Is(err, dcerpc.ErrPresentationContextLimit) {
		t.Fatalf("context limit: %v", err)
	}
	if _, err := s.Dispatch(t.Context(), &dcerpc.Request{ContextID: 4000}, ndr.DefaultDataRepresentation, nil); !errors.Is(err, dcerpc.ErrNoPresentationContext) {
		t.Fatalf("context installed after rejected alter: %v", err)
	}
}
