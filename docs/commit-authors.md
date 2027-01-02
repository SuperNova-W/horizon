# Who wrote each commit

Git stores only the name and email set on somebody's laptop. Horizon links them to a member with facts from
Gitea. The first fact that applies wins:

1. **Club email.** The commit uses a member's club email. Upper and lower case do not matter.
2. **Push records.** One Gitea account first pushed more than half of the author's commits, and the author wrote
   more than half of what that account pushed. Commits with a club email are left out of both counts.
3. **Pull requests.** The commits are only in pull requests opened by one member.

Author names are never compared, and nobody links authors by hand. Addresses shared by bots and AI tools are
never linked by rules 2 and 3.

Code: `pipeline/identity.py`. `git_identity_mapping.source_name` records which fact was used.

## Limits

- Work committed before the repository moved to Gitea has no push record. It is linked only by club email or
  through later commits from the same address.
- Gitea lists at most five commits per push, so a few commits are missing from the records. The author is
  still linked by their other commits.
- If one member pushes all the work of somebody outside the club, that work is credited to the member.

The `identity_coverage` check warns when more than 10% of a repository's code has no known author.
