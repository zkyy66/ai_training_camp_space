package data

import "llm_gateway/internal/biz"

// providerFactory routes a protocol to its registered adapter. Adapters are
// constructed once and shared across requests; they only hold the long-lived
// *http.Client owned by *Data.
type providerFactory struct {
	providers map[biz.Protocol]biz.LLMProvider
}

// NewProviderFactory builds the protocol adapter registry. Unknown protocols
// return a typed *biz.GatewayError(adapter_not_registered, 503) instead of a
// panic, so a misconfigured model surfaces as a clear request error.
func NewProviderFactory(d *Data) biz.ProviderFactory {
	client := d.HTTPClient()
	return &providerFactory{
		providers: map[biz.Protocol]biz.LLMProvider{
			biz.ProtocolOpenAIResponses:   NewOpenAIResponsesAdapter(client),
			biz.ProtocolAnthropicMessages: NewAnthropicMessagesAdapter(client),
		},
	}
}

// ForProtocol implements biz.ProviderFactory.
func (f *providerFactory) ForProtocol(protocol biz.Protocol) (biz.LLMProvider, error) {
	provider, ok := f.providers[protocol]
	if !ok {
		return nil, biz.AdapterNotRegistered(protocol)
	}
	return provider, nil
}
