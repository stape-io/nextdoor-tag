# Nextdoor Conversions API Tag for Google Tag Manager Server Container

Nextdoor conversion API tag for Google Tag Manager server container allows sending site or app events and parameters directly to Nextdoor server using [Nextdoor API](https://developer.nextdoor.com/reference/conversions-track).

### There are three ways of sending events:

- **Standard** - select one of the standard names.
- **Inherit** from the client - tag will parse sGTM event names and match them to Nextdoor standard events.
- **Custom** - set a custom name.

Nextdoor CAPI tag automatically normalized and hashed with lowercase hex SHA256 format. All user parameters (plain text email, mobile identifier, IP address, and phone number).

The tag supports event deduplication.

### Click ID

The tag sends the Nextdoor click ID (`ndclid`) as `customer.click_id`. It uses the first value found, in this order:

1. The **Click ID** property in the tag's user data parameters.
2. The `click_id` event data parameter.
3. The `ndclid` URL parameter of the page.
4. The `ndclid` cookie, set by the Nextdoor Pixel in the browser.
5. The `_ndclid` cookie, set by this tag.

When a click ID is found, the tag stores it in the `_ndclid` cookie for 1 year, unless **Not set Click ID cookie** is enabled.

If the server container can't read your website's cookies (for example, because it runs on a different domain), send the value of the `ndclid` cookie as the `click_id` event parameter.

## Useful links:

- [Step-by-step guide on how to configure Nextdoor Conversions API Tag for Google Tag Manager Server Container](https://stape.io/blog/nextdoor-server-side-tracking)

## Open Source

The **Nextdoor Tag for GTM Server Side** is developed and maintained by [Stape Team](https://stape.io/) under the Apache 2.0 license.

### GTM Gallery Status
🟢 [Listed](https://tagmanager.google.com/gallery/#/owners/stape-io/templates/nextdoor-tag)
