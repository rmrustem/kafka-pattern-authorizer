package io.github.rmrustem.kafka.authorizer;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

class PatternAuthorizerTest {

    private PatternAuthorizer authorizer;

    @BeforeEach
    void setUp() {
        authorizer = new PatternAuthorizer();
        Map<String, Object> configs = new HashMap<>();
        configs.put("super.users", "User:admin;User:system");
        authorizer.configure(configs);
    }

    private AuthorizableRequestContext mockContext(String principalName) {
        AuthorizableRequestContext context = Mockito.mock(AuthorizableRequestContext.class);
        when(context.principal()).thenReturn(new KafkaPrincipal(KafkaPrincipal.USER_TYPE, principalName));
        return context;
    }

    private Action action(ResourceType type, String name, AclOperation op) {
        return new Action(op, new ResourcePattern(type, name, PatternType.LITERAL), 1, true, true);
    }

    @Test
    void testSuperUser() {
        AuthorizableRequestContext context = mockContext("admin");
        List<Action> actions = Collections.singletonList(action(ResourceType.TOPIC, "any", AclOperation.WRITE));
        List<AuthorizationResult> results = authorizer.authorize(context, actions);
        assertEquals(AuthorizationResult.ALLOWED, results.get(0));
    }

    @Test
    void testProduceTopic() {
        AuthorizableRequestContext context = mockContext("topicA");
        
        // Allowed: DESCRIBE and WRITE on topicA
        List<Action> actions = Arrays.asList(
            action(ResourceType.TOPIC, "topicA", AclOperation.DESCRIBE),
            action(ResourceType.TOPIC, "topicA", AclOperation.WRITE)
        );
        List<AuthorizationResult> results = authorizer.authorize(context, actions);
        assertEquals(AuthorizationResult.ALLOWED, results.get(0));
        assertEquals(AuthorizationResult.ALLOWED, results.get(1));

        // Denied: READ on topicA
        results = authorizer.authorize(context, Collections.singletonList(action(ResourceType.TOPIC, "topicA", AclOperation.READ)));
        assertEquals(AuthorizationResult.DENIED, results.get(0));

        // Denied: WRITE on topicB
        results = authorizer.authorize(context, Collections.singletonList(action(ResourceType.TOPIC, "topicB", AclOperation.WRITE)));
        assertEquals(AuthorizationResult.DENIED, results.get(0));
    }

    @Test
    void testProduceWildcard() {
        AuthorizableRequestContext context = mockContext("*");
        List<Action> actions = Arrays.asList(
            action(ResourceType.TOPIC, "topicA", AclOperation.WRITE),
            action(ResourceType.TOPIC, "topicB", AclOperation.WRITE)
        );
        List<AuthorizationResult> results = authorizer.authorize(context, actions);
        assertEquals(AuthorizationResult.ALLOWED, results.get(0));
        assertEquals(AuthorizationResult.ALLOWED, results.get(1));
    }

    @Test
    void testConsumeTopicAndGroup() {
        AuthorizableRequestContext context = mockContext("topicA@groupG");

        // Allowed: READ and DESCRIBE on topicA AND groupG
        List<Action> actions = Arrays.asList(
            action(ResourceType.TOPIC, "topicA", AclOperation.DESCRIBE),
            action(ResourceType.TOPIC, "topicA", AclOperation.READ),
            action(ResourceType.GROUP, "groupG", AclOperation.DESCRIBE),
            action(ResourceType.GROUP, "groupG", AclOperation.READ)
        );
        List<AuthorizationResult> results = authorizer.authorize(context, actions);
        assertEquals(AuthorizationResult.ALLOWED, results.get(0));
        assertEquals(AuthorizationResult.ALLOWED, results.get(1));
        assertEquals(AuthorizationResult.ALLOWED, results.get(2));
        assertEquals(AuthorizationResult.ALLOWED, results.get(3));

        // Denied: WRITE on topicA
        results = authorizer.authorize(context, Collections.singletonList(action(ResourceType.TOPIC, "topicA", AclOperation.WRITE)));
        assertEquals(AuthorizationResult.DENIED, results.get(0));

        // Denied: READ on groupX
        results = authorizer.authorize(context, Collections.singletonList(action(ResourceType.GROUP, "groupX", AclOperation.READ)));
        assertEquals(AuthorizationResult.DENIED, results.get(0));
    }

    @Test
    void testProduceAndConsume() {
        // can produce to topicP and consume topicC with groupG
        AuthorizableRequestContext context = mockContext("topicP|topicC@groupG");

        // Produce intent
        List<Action> produceActions = Arrays.asList(
            action(ResourceType.TOPIC, "topicP", AclOperation.DESCRIBE),
            action(ResourceType.TOPIC, "topicP", AclOperation.WRITE)
        );
        List<AuthorizationResult> produceResults = authorizer.authorize(context, produceActions);
        assertEquals(AuthorizationResult.ALLOWED, produceResults.get(0));
        assertEquals(AuthorizationResult.ALLOWED, produceResults.get(1));

        // Consume intent
        List<Action> consumeActions = Arrays.asList(
            action(ResourceType.TOPIC, "topicC", AclOperation.DESCRIBE),
            action(ResourceType.TOPIC, "topicC", AclOperation.READ),
            action(ResourceType.GROUP, "groupG", AclOperation.DESCRIBE),
            action(ResourceType.GROUP, "groupG", AclOperation.READ)
        );
        List<AuthorizationResult> consumeResults = authorizer.authorize(context, consumeActions);
        assertEquals(AuthorizationResult.ALLOWED, consumeResults.get(0));
        assertEquals(AuthorizationResult.ALLOWED, consumeResults.get(1));
        assertEquals(AuthorizationResult.ALLOWED, consumeResults.get(2));
        assertEquals(AuthorizationResult.ALLOWED, consumeResults.get(3));
    }

    @Test
    void testConsumeWildcardTopic() {
        AuthorizableRequestContext context = mockContext("*@groupG");

        List<Action> actions = Arrays.asList(
            action(ResourceType.TOPIC, "anyTopic", AclOperation.READ),
            action(ResourceType.GROUP, "groupG", AclOperation.READ)
        );
        List<AuthorizationResult> results = authorizer.authorize(context, actions);
        assertEquals(AuthorizationResult.ALLOWED, results.get(0));
        assertEquals(AuthorizationResult.ALLOWED, results.get(1));
    }
}
