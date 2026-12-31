# Schema evolution

Schemas describe logical properties and do not create physical columns. Create a schema using --tenant and --file. Evolve with the next integer version. Existing field definitions must remain unchanged and new fields must be optional. The validator supports strings, numbers, booleans, objects, arrays and string enumerations. Older versions remain available for late arrivals.

Fields support Minimum and Maximum for numbers and MinLength and MaxLength for strings and arrays. Unknown properties are rejected. Use --approve-compatible on schema evolve to explicitly approve widening a string enumeration. Destructive changes require a new stream or an external migration.
