Upgrading
=========

## To 15.11

The data store now uses Box Java SDK 10 instead of SDK 5. Data store parameters keep their names
and meanings, and you do not have to re-index. Check the following.

### Scripts

The properties under `file.*` keep their names and value types; for example, dates are still
`java.util.Date`. The bundled script template needs no change.

A script that names a class of the old SDK (`com.box.sdk.*`) no longer works. Compare the name of
the value instead:

| Before | After |
| --- | --- |
| `file.shared_link.effectiveAccess == com.box.sdk.BoxSharedLink.Access.COMPANY` | `file.shared_link.effectiveAccess.name() == 'COMPANY'` |
| `file.permissions.contains(com.box.sdk.BoxFile.Permission.CAN_DOWNLOAD)` | `file.permissions.toString().contains('CAN_DOWNLOAD')` |

The objects under `file.*` now only hold the data Box returned. The following are gone:

- methods of the old SDK that called the Box API or changed an object, such as setters and
  `getResource()` on users, groups, collaborations and collections;
- properties that were always empty because Box does not send them for a nested object, such as
  `file.created_by.language`, `file.created_by.role` or `file.parent.syncState`.

`file.lock.id` no longer has double quotes around it.

### Server clock

Keep the clock of the Fess server synchronized, for example with NTP. The new SDK signs the
authentication request with the server time and does not retry with Box's time when it is wrong.

### Failure URLs

The error names of failure URLs changed from `com.box.sdk.BoxAPIException` and
`com.box.sdk.BoxAPIResponseException` to `com.box.sdkgen.box.errors.BoxAPIError` and
`com.box.sdkgen.box.errors.BoxSDKError`. Update **Ignore Failure Types** if it lists the old names.
