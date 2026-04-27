package io.github.rmrustem.kafka.authorizer;

import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.server.authorizer.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

public class PatternAuthorizer implements Authorizer {
    private static final Logger log = LoggerFactory.getLogger(PatternAuthorizer.class);

    private Set<KafkaPrincipal> superUsers = Collections.emptySet();

    @Override
    public void configure(Map<String, ?> configs) {
        String superUsersString = (String) configs.get("super.users");
        if (superUsersString != null && !superUsersString.isEmpty()) {
            this.superUsers = Arrays.stream(superUsersString.split(";"))
                    .filter(s -> !s.isEmpty())
                    .map(this::parsePrincipal)
                    .filter(Objects::nonNull)
                    .collect(Collectors.toSet());
        }
        log.info("PatternAuthorizer configured with super users: {}", superUsers);
    }

    private KafkaPrincipal parsePrincipal(String str) {
        if (str == null || str.isEmpty()) return null;
        String[] parts = str.split(":", 2);
        if (parts.length == 2) {
            return new KafkaPrincipal(parts[0], parts[1]);
        } else {
            return new KafkaPrincipal(KafkaPrincipal.USER_TYPE, str);
        }
    }

    @Override
    public Map<Endpoint, ? extends CompletionStage<Void>> start(AuthorizerServerInfo serverInfo) {
        return serverInfo.endpoints().stream()
                .collect(Collectors.toMap(endpoint -> endpoint, endpoint -> CompletableFuture.completedFuture(null)));
    }

    @Override
    public List<AuthorizationResult> authorize(AuthorizableRequestContext requestContext, List<Action> actions) {
        KafkaPrincipal principal = requestContext.principal();

        if (superUsers.contains(principal)) {
            return actions.stream()
                    .map(action -> AuthorizationResult.ALLOWED)
                    .toList();
        }

        String principalName = principal.getName();
        List<Rule> rules = parseRules(principalName);

        return actions.stream()
                .map(action -> authorizeAction(action, rules))
                .toList();
    }

    private AuthorizationResult authorizeAction(Action action, List<Rule> rules) {
        ResourceType resourceType = action.resourcePattern().resourceType();
        String resourceName = action.resourcePattern().name();
        org.apache.kafka.common.acl.AclOperation operation = action.operation();

        for (Rule rule : rules) {
            if (rule.matches(resourceType, resourceName, operation)) {
                return AuthorizationResult.ALLOWED;
            }
        }

        return AuthorizationResult.DENIED;
    }

    private List<Rule> parseRules(String principalName) {
        if (principalName == null || principalName.isEmpty()) {
            return Collections.emptyList();
        }

        List<Rule> rules = new ArrayList<>();
        String[] tokens = principalName.split("\\|");
        for (String token : tokens) {
            token = token.trim();
            if (token.isEmpty()) continue;

            if (token.contains("@")) {
                String[] parts = token.split("@", 2);
                String topic = parts[0];
                String group = parts[1];
                rules.add(new ConsumeRule(topic, group));
            } else {
                rules.add(new ProduceRule(token));
            }
        }
        return rules;
    }

    @Override
    public List<? extends CompletionStage<AclCreateResult>> createAcls(AuthorizableRequestContext requestContext, List<AclBinding> aclBindings) {
        return aclBindings.stream()
                .map(acl -> CompletableFuture.completedFuture(new AclCreateResult(new ApiException("PatternAuthorizer does not support stored ACLs"))))
                .toList();
    }

    @Override
    public List<? extends CompletionStage<AclDeleteResult>> deleteAcls(AuthorizableRequestContext requestContext, List<AclBindingFilter> aclBindingFilters) {
        return aclBindingFilters.stream()
                .map(filter -> CompletableFuture.completedFuture(new AclDeleteResult(new ApiException("PatternAuthorizer does not support stored ACLs"))))
                .toList();
    }

    @Override
    public Iterable<AclBinding> acls(AclBindingFilter filter) {
        return Collections.emptyList();
    }

    @Override
    public void close() {
    }

    sealed interface Rule permits ProduceRule, ConsumeRule {
        boolean matches(ResourceType resourceType, String resourceName, org.apache.kafka.common.acl.AclOperation operation);
    }

    record ProduceRule(String topicPattern) implements Rule {
        @Override
        public boolean matches(ResourceType resourceType, String resourceName, org.apache.kafka.common.acl.AclOperation operation) {
            if (resourceType == ResourceType.TOPIC) {
                boolean topicMatch = topicPattern.equals("*") || topicPattern.equals(resourceName);
                if (topicMatch) {
                    // Production typically requires WRITE and DESCRIBE
                    return operation == org.apache.kafka.common.acl.AclOperation.WRITE ||
                           operation == org.apache.kafka.common.acl.AclOperation.DESCRIBE ||
                           operation == org.apache.kafka.common.acl.AclOperation.CREATE; // Creation of topic if auto-create enabled
                }
            }
            return false;
        }
    }

    record ConsumeRule(String topicPattern, String groupPattern) implements Rule {
        @Override
        public boolean matches(ResourceType resourceType, String resourceName, org.apache.kafka.common.acl.AclOperation operation) {
            if (resourceType == ResourceType.TOPIC) {
                boolean topicMatch = topicPattern.equals("*") || topicPattern.equals(resourceName);
                if (topicMatch) {
                    // Consumption requires READ and DESCRIBE on topic
                    return operation == org.apache.kafka.common.acl.AclOperation.READ ||
                           operation == org.apache.kafka.common.acl.AclOperation.DESCRIBE;
                }
            } else if (resourceType == ResourceType.GROUP) {
                boolean groupMatch = groupPattern.equals("*") || groupPattern.equals(resourceName);
                if (groupMatch) {
                    // Consumption requires READ and DESCRIBE on group
                    return operation == org.apache.kafka.common.acl.AclOperation.READ ||
                           operation == org.apache.kafka.common.acl.AclOperation.DESCRIBE;
                }
            }
            return false;
        }
    }
}
