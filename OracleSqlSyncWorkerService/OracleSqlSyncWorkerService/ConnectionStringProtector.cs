using System;
using System.Security.Cryptography;
using System.Text;

public static class ConnectionStringProtector
{
    public static string Decrypt(string encryptedBase64)
    {
        if (string.IsNullOrWhiteSpace(encryptedBase64))
            throw new ArgumentException("Encrypted connection string is empty.");

        byte[] encryptedBytes = Convert.FromBase64String(encryptedBase64);

        byte[] decryptedBytes = ProtectedData.Unprotect(
            encryptedBytes,
            null,
            DataProtectionScope.LocalMachine // Recommended for Windows Service
        );

        return Encoding.UTF8.GetString(decryptedBytes);
    }
}
