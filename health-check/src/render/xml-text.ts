// The characters a Word file can't hold, as one definition (DECISIONS.md 916): XML 1.0 has no place for most
// control characters, a lone half of a surrogate pair, U+FFFE or U+FFFF, and one of them makes a file Word
// calls corrupt. Tab, line feed and carriage return are XML's own and are kept. Every Word file we write,
// and what is held to plain text, read this one source, so they can't drift.

export const XML_UNSAFE_SOURCE = String.raw`[\u0000-\u0008\u000B\u000C\u000E-\u001F\uFFFE\uFFFF]|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]`;

const XML_UNSAFE = new RegExp(XML_UNSAFE_SOURCE, "g");

/** Text Word can hold: each character it can't becomes U+FFFD, so the reader sees something was there. */
export const xmlSafe = (text: string): string => text.replace(XML_UNSAFE, "\uFFFD");
