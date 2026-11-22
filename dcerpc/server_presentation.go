package dcerpc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	rpcerrors "github.com/oiweiwei/go-msrpc/dcerpc/errors"
	"github.com/oiweiwei/go-msrpc/ndr"
)

// ServerPresentation holds the presentation contexts negotiated on one incoming
// connection. Its zero value is ready for use. The transport owns framing,
// authentication and reassembly, and supplies complete, verified PDUs.
type ServerPresentation struct {
	mu         sync.RWMutex
	interfaces []serverInterface
	contexts   map[uint16]*serverInterface
}

type serverInterface struct {
	syntax SyntaxID
	handle ServerHandle
}

// ErrPresentationContextLimit reports that accepting a negotiation would
// exceed the connection's limit on presentation contexts.
var ErrPresentationContextLimit = errors.New("dcerpc: presentation context limit exceeded")

// Register associates an abstract syntax with its generated server handler.
// Register all interfaces before processing the first bind.
func (s *ServerPresentation) Register(syntax *SyntaxID, handle ServerHandle) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if syntax == nil || syntax.IfUUID == nil || handle == nil {
		return errors.New("dcerpc: missing server syntax or handler")
	}
	if s.contexts != nil {
		return errors.New("dcerpc: cannot register an interface after bind")
	}
	if s.lookup(syntax) != nil {
		return errors.New("dcerpc: server interface already registered")
	}
	registered := *syntax
	registered.IfUUID = new(*syntax.IfUUID)
	s.interfaces = append(s.interfaces, serverInterface{syntax: registered, handle: handle})
	return nil
}

func (s *ServerPresentation) lookup(syntax *SyntaxID) *serverInterface {
	for i := range s.interfaces {
		if s.interfaces[i].syntax.Is(syntax) {
			return &s.interfaces[i]
		}
	}
	return nil
}

// Negotiate returns the ordered presentation results for a BindAck or
// AlterContextResponse. NDR 2.0 is supported. A protocol error leaves the
// previous bindings intact.
func (s *ServerPresentation) Negotiate(pdu PDU) ([]*Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var offers []*Context
	switch p := pdu.(type) {
	case *Bind:
		if p == nil || s.contexts != nil {
			return nil, rpcerrors.ProtocolError
		}
		offers = p.ContextList
	case *AlterContext:
		if p == nil || s.contexts == nil {
			return nil, rpcerrors.ProtocolError
		}
		offers = p.ContextList
	default:
		return nil, rpcerrors.ProtocolError
	}

	results := make([]*Result, 0, len(offers))
	added := make(map[uint16]*serverInterface)
	for _, offer := range offers {
		if offer == nil || offer.AbstractSyntax == nil || offer.AbstractSyntax.IfUUID == nil || len(offer.TransferSyntaxes) == 0 {
			return nil, rpcerrors.ProtocolError
		}
		iface := s.lookup(offer.AbstractSyntax)
		supportsNDR := slices.ContainsFunc(offer.TransferSyntaxes, TransferNDRSyntaxV2_0.Is)
		current := s.contexts[offer.ContextID]
		if current == nil {
			current = added[offer.ContextID]
		}
		if current != nil && (current != iface || !supportsNDR) {
			return nil, fmt.Errorf("presentation context %d already negotiated: %w", offer.ContextID, rpcerrors.ProtocolError)
		}
		result := &Result{DefResult: ProviderRejection, TransferSyntax: &SyntaxID{}}
		switch {
		case iface == nil:
			result.ProviderReason = AbstractSyntaxNotSupported
		case !supportsNDR:
			result.ProviderReason = ProposedTransferSyntaxesNotSupported
		default:
			result.DefResult, result.TransferSyntax = Acceptance, TransferNDRSyntaxV2_0
			if current == nil {
				added[offer.ContextID] = iface
			}
		}
		results = append(results, result)
	}

	// MS-RPCE 3.3.3.5.5 limits the number of retained presentation contexts.
	if len(s.contexts)+len(added) > 4000*len(s.interfaces) {
		return nil, ErrPresentationContextLimit
	}
	if s.contexts == nil {
		s.contexts = make(map[uint16]*serverInterface)
	}
	maps.Copy(s.contexts, added)
	return results, nil
}

// Dispatch invokes the handler selected by the request's presentation context.
// The returned operation marshals the response with MarshalNDRResponse. This
// dispatcher serves interface calls. Object UUID routing belongs to an exporter.
func (s *ServerPresentation) Dispatch(ctx context.Context, req *Request, drep ndr.DataRepresentation, stub []byte) (Operation, error) {
	if req == nil {
		return nil, rpcerrors.ProtocolError
	}
	if req.ObjectUUID != nil {
		return nil, ErrObjectUUIDMismatch
	}
	s.mu.RLock()
	iface := s.contexts[req.ContextID]
	s.mu.RUnlock()
	if iface == nil {
		return nil, ErrNoPresentationContext
	}
	op, err := iface.handle(ctx, int(req.OpNum), ndr.NDR20(stub, drep))
	if err == nil && op == nil {
		return nil, rpcerrors.OperationRangeError
	}
	return op, err
}
