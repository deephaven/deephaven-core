---
title: How can I find which Core version added a particular feature or fix?
---

Find the commit that made the change, then check which release tags contain it:

1. Search the [pull requests](https://github.com/deephaven/deephaven-core/pulls?q=is%3Apr+is%3Amerged) in the deephaven-core GitHub repository for the feature name or issue number, or browse the [commits on `main`](https://github.com/deephaven/deephaven-core/commits/main/). The title of each commit ends with its pull request number, such as `(#8947)`.
2. Open the commit's page. From the commit list, click the commit's title. From a pull request, click the commit hash in the message that says it was merged.
3. Below the commit message, look at the branches and tags that contain the commit. The earliest release tag is the first version that includes this commit. Any later tags are releases that also include it.

For example, the following commit was first released in 42.7:

![A commit page with branches and tags highlighted](../../assets/reference/community-questions/commitmessage.png)

If the change was also backported to an older release line, it has a separate commit there with its own tags, so an older version may include it. Search the pull requests for the same issue number, such as `DH-23906`, and check each commit. The commit in this example is a backport, and its message links to the original pull request.

If none of the change's commits has a release tag, the change hasn't been released yet.

The deephaven-core repository holds only Core changes. Web UI changes are tagged in the [deephaven/web-client-ui](https://github.com/deephaven/web-client-ui) repository.
