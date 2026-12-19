package ma.emsi.sanpedro;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import javax.security.sasl.AuthenticationException;
import org.apache.hive.service.auth.PasswdAuthenticationProvider;

/**
 * Spark Thrift Server login (hive.server2.authentication=CUSTOM).
 * A user exists when the environment holds THRIFT_USER_<NAME>=<password> (NAME in upper case);
 * passwords are compared in constant time. No user file, no LDAP: the secrets come from .env.
 */
public class EnvPasswdAuthenticator implements PasswdAuthenticationProvider {
    @Override
    public void Authenticate(String user, String password) throws AuthenticationException {
        if (user == null || password == null || !user.matches("[A-Za-z0-9_]{1,32}")) {
            throw new AuthenticationException("invalid credentials");
        }
        String expected = System.getenv("THRIFT_USER_" + user.toUpperCase());
        if (expected == null || expected.isEmpty()
                || !MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                                          password.getBytes(StandardCharsets.UTF_8))) {
            throw new AuthenticationException("invalid credentials for user " + user);
        }
    }
}
