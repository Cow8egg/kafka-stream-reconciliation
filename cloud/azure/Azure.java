package reconcile;

import com.azure.core.credential.*;
import com.azure.identity.ManagedIdentityCredentialBuilder;
import java.time.Duration;
import java.util.*;
import javax.security.auth.callback.*;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.*;

/** Azure Event Hubs probe using a system-assigned managed identity on an Azure host. */
public final class Azure {
  private Azure() {}

  static String endpoint(String namespace) {
    if (!namespace.matches("[a-z][a-z0-9-]{4,48}[a-z0-9]"))
      throw new IllegalArgumentException("Expected a single Event Hubs namespace");
    return namespace + ".servicebus.windows.net";
  }

  /** Supplies short-lived tokens to Kafka in memory. */
  public static final class Identity implements AuthenticateCallbackHandler {
    private String scope;

    /** Created by the Kafka client. */
    public Identity() {}

    @Override
    public void configure(
        Map<String, ?> config, String mechanism, List<AppConfigurationEntry> entries) {
      String host = endpoint(System.getenv("EVENTHUB_NAMESPACE"));
      if (!"OAUTHBEARER".equals(mechanism)) throw new IllegalArgumentException("Expected OAuth");
      scope = "https://" + host + "/.default";
    }

    @Override
    public void handle(Callback[] callbacks) throws UnsupportedCallbackException {
      for (Callback callback : callbacks) {
        if (!(callback instanceof OAuthBearerTokenCallback request))
          throw new UnsupportedCallbackException(callback);
        var credential = new ManagedIdentityCredentialBuilder().build();
        var token =
            Objects.requireNonNull(
                credential
                    .getToken(new TokenRequestContext().addScopes(scope))
                    .block(Duration.ofSeconds(15)));
        request.token(
            new OAuthBearerToken() {
              public String value() {
                return token.getToken();
              }

              public Set<String> scope() {
                return Set.of(Identity.this.scope);
              }

              public long lifetimeMs() {
                return token.getExpiresAt().toInstant().toEpochMilli();
              }

              public Long startTimeMs() {
                return null;
              }

              public String principalName() {
                return "managed-identity";
              }
            });
      }
    }

    @Override
    public void close() {}
  }

  /**
   * Runs the offline check or explicitly publishes and reconsumes synthetic records.
   *
   * @param args check or probe
   * @throws Exception on authentication, I/O, offset or payload mismatch
   */
  public static void main(String[] args) throws Exception {
    if (args[0].equals("check")) {
      Common.check(Common.oauth(endpoint("demo-lab") + ":9093", Identity.class));
      try {
        endpoint("demo-lab.invalid");
        throw new AssertionError();
      } catch (IllegalArgumentException expected) {
        System.out.println("Azure offline namespace and OAuth checks passed");
      }
      return;
    }
    if (!args[0].equals("probe")) throw new IllegalArgumentException("Use check or probe");
    var props =
        Common.oauth(endpoint(System.getenv("EVENTHUB_NAMESPACE")) + ":9093", Identity.class);
    Broker.seed(props, false);
    var records = Common.snapshot(props);
    System.out.println(
        "Event Hubs roundtrip: "
            + records.size()
            + " verified records at partition ends 15 and 12");
  }
}
