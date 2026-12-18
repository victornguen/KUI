package kafka

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOAuthBearer(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		user, secret, _ := r.BasicAuth()
		assert.Equal(t, "kui", user)
		assert.Equal(t, "s3cret", secret)
		assert.NoError(t, r.ParseForm())
		assert.Equal(t, "client_credentials", r.Form.Get("grant_type"))
		assert.Equal(t, "kafka", r.Form.Get("scope"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"token-1","token_type":"Bearer","expires_in":3600}`))
	}))
	defer server.Close()

	mechanism, err := saslMechanism(SASLConfig{Mechanism: "oauthbearer", OAuth: &OAuthConfig{
		TokenURL: server.URL, ClientID: "kui", ClientSecret: "s3cret", Scopes: []string{"kafka"},
		Extensions: map[string]string{"logicalCluster": "lkc-1"},
	}})
	require.NoError(t, err)
	assert.Equal(t, "OAUTHBEARER", mechanism.Name())
	for range 2 {
		_, message, err := mechanism.Authenticate(t.Context(), "broker:9092")
		require.NoError(t, err)
		assert.Contains(t, string(message), "auth=Bearer token-1\x01logicalCluster=lkc-1\x01")
	}
	assert.Equal(t, 1, calls, "the token is kept until it expires")

	_, err = saslMechanism(SASLConfig{Mechanism: "OAUTHBEARER"})
	assert.ErrorContains(t, err, "sasl.oauth.tokenURL")
}

func TestMSKIAM(t *testing.T) {
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "session")

	mechanism, err := saslMechanism(SASLConfig{Mechanism: "AWS_MSK_IAM"})
	require.NoError(t, err)
	assert.Equal(t, "AWS_MSK_IAM", mechanism.Name())
	_, message, err := mechanism.Authenticate(t.Context(), "b-1.demo.kafka.eu-west-1.amazonaws.com:9098")
	require.NoError(t, err)
	assert.Contains(t, string(message), `"x-amz-credential":"AKIDEXAMPLE/`)
	assert.Contains(t, string(message), `/eu-west-1/kafka-cluster/aws4_request"`)
	assert.Contains(t, string(message), `"x-amz-security-token":"session"`)
}

func TestProducerSendsUncompressedBatches(t *testing.T) {
	options, err := clientOptions(ClusterConfig{Name: "local", Brokers: []string{"localhost:9092"}})
	require.NoError(t, err)
	client, err := kgo.NewClient(options...)
	require.NoError(t, err)
	defer client.Close()
	assert.Equal(t, []kgo.CompressionCodec{kgo.NoCompression()}, client.OptValue(kgo.ProducerBatchCompression),
		"snappy, franz-go's default, is unreadable for consumers without a snappy library")
}
