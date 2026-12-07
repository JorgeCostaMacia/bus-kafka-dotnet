using System.Reflection;
using System.Text;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure;

/// <summary>
/// Prints the members of a configuration record for its <c>ToString</c>, with the SASL password hidden: a
/// configuration that a host logs, or that an exception message carries, must not leak the credential.
/// </summary>
internal static class ConfigurationPrinter
{
    /// <summary>The text written in place of a secret.</summary>
    public const string Hidden = "***";

    private const string SaslPassword = "SaslPassword";

    /// <summary>Writes every bound setting of the record (its public properties with a setter) as
    /// <c>Name = value</c>, the SASL password as <see cref="Hidden"/>.</summary>
    /// <param name="record">The configuration record.</param>
    /// <param name="builder">The builder of the record's <c>ToString</c>.</param>
    /// <returns><see langword="true"/>: members were written.</returns>
    public static bool Print(
        object record,
        StringBuilder builder
    )
    {
        bool first = true;

        foreach (PropertyInfo property in record.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance))
        {
            if (property.SetMethod is null || property.GetIndexParameters().Length > 0)
            {
                continue;
            }

            if (!first)
            {
                builder.Append(", ");
            }

            first = false;

            builder.Append(property.Name).Append(" = ");
            builder.Append(property.Name == SaslPassword ? Hidden : property.GetValue(record));
        }

        return true;
    }
}
