# Neoffice fork markers — version-16

Every Neoffice change to this branch is marked in place with `//// Neoffice — <reason>`, so that
`grep -rn "////"` maps our whole divergence from upstream `version-16` before a merge. A change that cannot
carry a comment is listed here.

This branch holds what Frappe 16 needs from us that the theme cannot carry. It is filled lot by lot from
`version-15`, whose own manifest stays the reference until a change is ported.

- Website pages (sign-in, password, account, messages, errors): the site header and footer upstream 16 removes
  are kept. Marked in each template.
