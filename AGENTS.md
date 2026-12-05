# Comments

- Prefer clear names, types, structure, and tests over comments.
- Explain only non-obvious reasons, conditions that must remain true, promises to callers, or external limits. Never restate code, syntax, or change history.
- Put public API documentation at the declaration and local explanations beside the relevant code. Move long design discussions to design documents.
- Document only behavior callers need that types do not express: inputs, results, errors, resource ownership, concurrency, complexity, or units.
- Describe stable purpose and requirements, not incidental implementation details. Update documentation with any behavior change.
- Add detail only where hidden risk requires it, such as public APIs, unsafe code, hardware rules, or external protocols.
- Delete a comment if an expert reader would lose nothing without it.
