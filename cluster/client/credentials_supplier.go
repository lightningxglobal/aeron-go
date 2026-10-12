package client

// MaxCredentialsLength bounds opaque credentials supplied for cluster authentication.
const MaxCredentialsLength = 4096

// CredentialsSupplier provides opaque credentials for cluster authentication.
// Returned slices are copied by the client and must remain stable until the
// client call returns. Suppliers are called by the client polling goroutine.
// Supplier errors are reported without their text because they may contain credentials.
type CredentialsSupplier interface {
	EncodedCredentials() ([]byte, error)
	OnChallenge(encodedChallenge []byte) ([]byte, error)
}

// NullCredentialsSupplier supplies empty credentials for unauthenticated connections.
type NullCredentialsSupplier struct{}

func (NullCredentialsSupplier) EncodedCredentials() ([]byte, error) {
	return nil, nil
}

func (NullCredentialsSupplier) OnChallenge([]byte) ([]byte, error) {
	return nil, nil
}
