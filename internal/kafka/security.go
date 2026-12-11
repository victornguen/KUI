package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ACL is one access control entry, with enum names as Kafka prints them.
type ACL struct {
	Principal    string `json:"principal"`    // e.g. User:alice
	Host         string `json:"host"`         // * for any
	ResourceType string `json:"resourceType"` // TOPIC, GROUP, CLUSTER, TRANSACTIONAL_ID, DELEGATION_TOKEN
	ResourceName string `json:"resourceName"`
	Pattern      string `json:"pattern"`    // LITERAL or PREFIXED
	Operation    string `json:"operation"`  // READ, WRITE, ALL, ...
	Permission   string `json:"permission"` // ALLOW or DENY
}

// ErrNoAuthorizer: the brokers run without an authorizer, so ACLs do not apply.
var ErrNoAuthorizer = errors.New("kafka: the brokers have no authorizer configured, so ACLs are off")

// ACLs lists every ACL, sorted by principal and resource.
func (c *Clusters) ACLs(ctx context.Context, name string) ([]ACL, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	all := kadm.NewACLs().AnyResource().Allow().Deny().AllowHosts().DenyHosts().
		Operations(kadm.OpAny).ResourcePatternType(kadm.ACLPatternAny)
	results, err := cluster.admin.DescribeACLs(ctx, all)
	if err = aclError(err, results); err != nil {
		return nil, err
	}
	acls := []ACL{}
	for _, result := range results {
		for _, described := range result.Described {
			acls = append(acls, ACL{
				Principal: described.Principal, Host: described.Host,
				ResourceType: described.Type.String(), ResourceName: described.Name, Pattern: described.Pattern.String(),
				Operation: described.Operation.String(), Permission: described.Permission.String(),
			})
		}
	}
	slices.SortFunc(acls, func(a, b ACL) int {
		return strings.Compare(a.Principal+"\x00"+a.ResourceType+"\x00"+a.ResourceName+"\x00"+a.Operation,
			b.Principal+"\x00"+b.ResourceType+"\x00"+b.ResourceName+"\x00"+b.Operation)
	})
	return acls, nil
}

func aclError(err error, results kadm.DescribeACLsResults) error {
	if err == nil {
		for _, result := range results {
			if result.Err != nil {
				err = withMessage(result.Err, result.ErrMessage)
				break
			}
		}
	}
	if errors.Is(err, kerr.SecurityDisabled) {
		return ErrNoAuthorizer
	}
	return err
}

// builder turns one exact ACL into a kadm builder for create or delete.
func (acl ACL) builder() (*kadm.ACLBuilder, error) {
	if !strings.Contains(acl.Principal, ":") {
		return nil, invalidf("principal: expected Type:name, e.g. User:alice")
	}
	resource, err := kmsg.ParseACLResourceType(acl.ResourceType)
	if err != nil {
		return nil, invalidf("resourceType: %v", err)
	}
	pattern, err := kmsg.ParseACLResourcePatternType(cmp.Or(acl.Pattern, "LITERAL"))
	if err != nil || (pattern != kadm.ACLPatternLiteral && pattern != kadm.ACLPatternPrefixed) {
		return nil, invalidf("pattern: expected LITERAL or PREFIXED")
	}
	operation, err := kmsg.ParseACLOperation(acl.Operation)
	if err != nil || operation == kadm.OpAny {
		return nil, invalidf("operation: expected one such as READ, WRITE or ALL")
	}
	host := cmp.Or(acl.Host, "*")
	builder := kadm.NewACLs().Operations(operation).ResourcePatternType(pattern)
	if resource != kmsg.ACLResourceTypeCluster && acl.ResourceName == "" {
		return nil, invalidf("resourceName is required")
	}
	switch resource {
	case kmsg.ACLResourceTypeTopic:
		builder.Topics(acl.ResourceName)
	case kmsg.ACLResourceTypeGroup:
		builder.Groups(acl.ResourceName)
	case kmsg.ACLResourceTypeCluster:
		builder.Clusters()
	case kmsg.ACLResourceTypeTransactionalId:
		builder.TransactionalIDs(acl.ResourceName)
	case kmsg.ACLResourceTypeDelegationToken:
		builder.DelegationTokens(acl.ResourceName)
	default:
		return nil, invalidf("resourceType: expected TOPIC, GROUP, CLUSTER, TRANSACTIONAL_ID or DELEGATION_TOKEN")
	}
	switch strings.ToUpper(acl.Permission) {
	case "ALLOW":
		builder.Allow(acl.Principal).AllowHosts(host)
	case "DENY":
		builder.Deny(acl.Principal).DenyHosts(host)
	default:
		return nil, invalidf("permission: expected ALLOW or DENY")
	}
	return builder, nil
}

// CreateACL adds one ACL.
func (c *Clusters) CreateACL(ctx context.Context, name string, acl ACL) error {
	cluster, builder, err := c.aclTarget(name, acl)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	results, err := cluster.admin.CreateACLs(ctx, builder)
	if err == nil {
		for _, result := range results {
			if result.Err != nil {
				err = withMessage(result.Err, result.ErrMessage)
			}
		}
	}
	return aclError(err, nil)
}

// DeleteACL removes exactly the given ACL.
func (c *Clusters) DeleteACL(ctx context.Context, name string, acl ACL) error {
	cluster, builder, err := c.aclTarget(name, acl)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	results, err := cluster.admin.DeleteACLs(ctx, builder)
	deleted := 0
	if err == nil {
		for _, result := range results {
			if result.Err != nil {
				err = withMessage(result.Err, result.ErrMessage)
			}
			deleted += len(result.Deleted)
		}
	}
	if err == nil && deleted == 0 {
		return fmt.Errorf("%w: no such ACL", ErrNotFound)
	}
	return aclError(err, nil)
}

func (c *Clusters) aclTarget(name string, acl ACL) (*cluster, *kadm.ACLBuilder, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, nil, err
	}
	builder, err := acl.builder()
	return cluster, builder, err
}

// SCRAMUser is a user with SCRAM credentials.
type SCRAMUser struct {
	User       string           `json:"user"`
	Mechanisms []SCRAMMechanism `json:"mechanisms"`
}

// SCRAMMechanism is one credential of a user.
type SCRAMMechanism struct {
	Mechanism  string `json:"mechanism"`
	Iterations int32  `json:"iterations"`
}

// SCRAMUsers lists users with SCRAM credentials, sorted by name.
func (c *Clusters) SCRAMUsers(ctx context.Context, name string) ([]SCRAMUser, error) {
	cluster, err := c.get(name)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	described, err := cluster.admin.DescribeUserSCRAMs(ctx)
	if err != nil {
		return nil, err
	}
	users := []SCRAMUser{}
	for _, user := range described.Sorted() {
		if user.Err != nil {
			if errors.Is(user.Err, kerr.ResourceNotFound) {
				continue
			}
			return nil, withMessage(user.Err, user.ErrMessage)
		}
		item := SCRAMUser{User: user.User, Mechanisms: []SCRAMMechanism{}}
		for _, info := range user.CredInfos {
			item.Mechanisms = append(item.Mechanisms, SCRAMMechanism{Mechanism: info.Mechanism.String(), Iterations: info.Iterations})
		}
		users = append(users, item)
	}
	return users, nil
}

func parseMechanism(value string) (kadm.ScramMechanism, error) {
	switch strings.ToUpper(strings.ReplaceAll(value, "_", "-")) {
	case "SCRAM-SHA-256":
		return kadm.ScramSha256, nil
	case "SCRAM-SHA-512":
		return kadm.ScramSha512, nil
	}
	return 0, invalidf("mechanism: expected SCRAM-SHA-256 or SCRAM-SHA-512")
}

// SetSCRAMPassword creates a user or changes its password for one mechanism.
func (c *Clusters) SetSCRAMPassword(ctx context.Context, name, user, mechanism, password string, iterations int32) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	parsed, err := parseMechanism(mechanism)
	if err != nil {
		return err
	}
	if user == "" || len(password) < 8 {
		return invalidf("user and a password of 8 or more characters are required")
	}
	if iterations == 0 {
		iterations = 8192
	}
	if iterations < 4096 || iterations > 16384 {
		return invalidf("iterations: expected 4096 to 16384")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	altered, err := cluster.admin.AlterUserSCRAMs(ctx, nil, []kadm.UpsertSCRAM{{User: user, Mechanism: parsed, Iterations: iterations, Password: password}})
	return scramError(altered, err)
}

// DeleteSCRAMUser removes every SCRAM credential of the user.
func (c *Clusters) DeleteSCRAMUser(ctx context.Context, name, user string) error {
	cluster, err := c.get(name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	described, err := cluster.admin.DescribeUserSCRAMs(ctx, user)
	if err != nil {
		return err
	}
	found, ok := described[user]
	if !ok || errors.Is(found.Err, kerr.ResourceNotFound) || len(found.CredInfos) == 0 {
		return fmt.Errorf("%w: no SCRAM user %q", ErrNotFound, user)
	}
	deletes := make([]kadm.DeleteSCRAM, 0, len(found.CredInfos))
	for _, info := range found.CredInfos {
		deletes = append(deletes, kadm.DeleteSCRAM{User: user, Mechanism: info.Mechanism})
	}
	altered, err := cluster.admin.AlterUserSCRAMs(ctx, deletes, nil)
	return scramError(altered, err)
}

func scramError(altered kadm.AlteredUserSCRAMs, err error) error {
	if err != nil {
		return err
	}
	for _, result := range altered {
		if result.Err != nil {
			return withMessage(result.Err, result.ErrMessage)
		}
	}
	return nil
}

// InvalidError is a bad request value.
type InvalidError struct{ Message string }

func (e *InvalidError) Error() string   { return e.Message }
func (e *InvalidError) HTTPStatus() int { return 400 }

func invalidf(format string, args ...any) error {
	return &InvalidError{Message: fmt.Sprintf(format, args...)}
}
