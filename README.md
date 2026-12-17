# Nextdoor Conversions API Tag for Google Tag Manager Server Container

The Nextdoor Conversions API tag for the Google Tag Manager server container sends site or app events and parameters directly to Nextdoor using the [Nextdoor Conversions API](https://developer.nextdoor.com/reference/conversions-track).

### There are three ways of sending events:

- **Standard** - select one of the event names supported by Nextdoor.
- **Inherit from client** - the tag maps the event name from the client (e.g. GA4's `begin_checkout`) to the matching Nextdoor event (`initiate_checkout`). The full mapping is in the field's help text. Names without a match are sent as `other`, which Nextdoor doesn't list as a supported event name.
- **Custom** - set a custom name. If it matches one of the [event names supported by Nextdoor](https://developer.nextdoor.com/reference/supported-conversion-events), it is sent as that event. Letter case doesn't matter, and spaces and hyphens are read as underscores (`Sign Up` is sent as `sign_up`). Any other name is sent as entered, and Nextdoor may not accept it.

### Automapping

The **Automap** checkboxes in the **Server**, **User**, **App** and **Custom Data Parameters** sections set whether the tag fills in each group from the event data. They are enabled by default, and each field's help text lists its mappings. Values entered manually in a section always override the automapped ones. If a checkbox is disabled, only the values set in the tag are sent for that group, so parameters that Nextdoor requires, such as **Event ID** and **Event Time Epoch**, must be entered manually.

### User data

The tag normalizes user data (such as email, phone number, name and address) and hashes it with SHA256, unless it is already hashed. The IP address, user agent and click ID are sent unhashed, as Nextdoor expects.

### Deduplication

To deduplicate events sent by both this tag and the Nextdoor Pixel, send the same event ID in both. The tag uses the `event_id` event data parameter, or `transaction_id` if there is no `event_id`. It can be overridden in the **Server Parameters** section.

### Click ID

The tag sends the Nextdoor click ID (`ndclid`) as `customer.click_id`. It uses the first value found, in this order:

1. The **Click ID** property in the tag's user data parameters.
2. The `click_id` event data parameter.
3. The `ndclid` URL parameter of the page.
4. The `ndclid` cookie, set by the Nextdoor Pixel in the browser, or the `common_cookie.ndclid` event data parameter.
5. The `_ndclid` cookie, set by this tag, or the `common_cookie._ndclid` event data parameter.

If **Automap User Data** is disabled, only the first source is used.

When a click ID is found, the tag stores it in the `_ndclid` cookie, for 1 year by default. The **Cookie Settings** section sets the cookie's domain, SameSite, HttpOnly and expiration, or turns the cookie off.

If the server container can't read your website's cookies (for example, because it runs on a different domain), enable **Add Common Cookie** in the Data Tag, or send the value of the `ndclid` cookie as the `click_id` event parameter.

## Useful links:

- [Step-by-step guide on how to configure Nextdoor Conversions API Tag for Google Tag Manager Server Container](https://stape.io/blog/nextdoor-server-side-tracking)

## Open Source

The **Nextdoor Tag for GTM Server Side** is developed and maintained by [Stape Team](https://stape.io/) under the Apache 2.0 license.

### GTM Gallery Status
🟢 [Listed](https://tagmanager.google.com/gallery/#/owners/stape-io/templates/nextdoor-tag)
