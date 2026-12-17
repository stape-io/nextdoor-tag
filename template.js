const JSON = require('JSON');
const Math = require('Math');
const Object = require('Object');
const computeEffectiveTldPlusOne = require('computeEffectiveTldPlusOne');
const createRegex = require('createRegex');
const getAllEventData = require('getAllEventData');
const getCookieValues = require('getCookieValues');
const getRequestHeader = require('getRequestHeader');
const getTimestampMillis = require('getTimestampMillis');
const getType = require('getType');
const makeInteger = require('makeInteger');
const makeNumber = require('makeNumber');
const makeString = require('makeString');
const parseUrl = require('parseUrl');
const sendHttpRequest = require('sendHttpRequest');
const setCookie = require('setCookie');
const sha256Sync = require('sha256Sync');

/*==============================================================================
==============================================================================*/

const eventData = getAllEventData();

if (shouldExitEarly(data, eventData)) {
  return data.gtmOnSuccess();
}

const commonCookie = eventData.common_cookie || {};

const mappedEvent = mapEvent(eventData, data);
setClickIdCookieIfNeeded(data, eventData, mappedEvent.customer.click_id);
sendTrackRequest(mappedEvent);

if (data.useOptimisticScenario) {
  return data.gtmOnSuccess();
}

/*==============================================================================
  Vendor related functions
==============================================================================*/

function sendTrackRequest(mappedEvent) {
  const postBody = mappedEvent;
  const postUrl = getPostUrl();

  sendHttpRequest(
    postUrl,
    (statusCode, headers, body) => {
      if (!data.useOptimisticScenario) {
        if (statusCode >= 200 && statusCode < 400) {
          data.gtmOnSuccess();
        } else {
          data.gtmOnFailure();
        }
      }
    },
    {
      headers: {
        authorization: 'Bearer ' + data.accessToken,
        'content-type': 'application/json',
        accept: 'application/json'
      },
      method: 'POST'
    },
    JSON.stringify(postBody)
  );
}

function getPostUrl() {
  return 'https://ads.nextdoor.com/v2/api/conversions/track';
}

function getEventName(eventData, data) {
  if (data.eventType === 'inherit') {
    const eventName = eventData.event_name;

    const gaToEventName = {
      page_view: 'page_view',
      'gtm.dom': 'page_view',
      view_item: 'view_content',
      search: 'search',
      add_to_cart: 'add_to_cart',
      add_to_wishlist: 'add_to_wishlist',
      begin_checkout: 'initiate_checkout',
      purchase: 'purchase',
      sign_up: 'sign_up',
      generate_lead: 'lead',

      complete_registration: 'sign_up',
      contact: 'lead',
      find_location: 'search',
      submit_application: 'lead',
      subscribe: 'subscribe',

      'gtm4wp.addProductToCartEEC': 'add_to_cart',
      'gtm4wp.productClickEEC': 'view_content',
      'gtm4wp.checkoutOptionEEC': 'initiate_checkout',
      'gtm4wp.checkoutStepEEC': 'initiate_checkout',
      'gtm4wp.orderCompletedEEC': 'purchase'
    };

    return gaToEventName[eventName] || getStandardEventName(eventName) || 'other';
  }

  if (data.eventType === 'standard') return data.eventNameStandard;

  return getStandardEventName(data.eventNameCustom) || data.eventNameCustom;
}

function getStandardEventName(eventName) {
  const STANDARD_EVENT_NAMES = [
    'purchase',
    'lead',
    'sign_up',
    'add_to_cart',
    'initiate_checkout',
    'page_view',
    'search',
    'view_content',
    'add_to_wishlist',
    'subscribe',
    'custom_conversion_1',
    'custom_conversion_2',
    'custom_conversion_3',
    'custom_conversion_4',
    'custom_conversion_5',
    'custom_conversion_6',
    'custom_conversion_7',
    'custom_conversion_8',
    'custom_conversion_9',
    'custom_conversion_10'
  ];

  if (!isValidValue(eventName)) return;

  // Accepts variations such as 'Sign Up', 'SIGN_UP' and 'sign-up'.
  const name = makeString(eventName).trim().toLowerCase().split(' ').join('_').split('-').join('_');
  return STANDARD_EVENT_NAMES.indexOf(name) !== -1 ? name : undefined;
}

function mapEvent(eventData, data) {
  let mappedData = {
    customer: {},
    custom: {}
  };

  mappedData = addServerData(eventData, mappedData);
  mappedData = addUserData(eventData, mappedData);
  mappedData = addCustomData(eventData, mappedData);
  mappedData = addAppData(eventData, mappedData);
  mappedData = hashDataIfNeeded(mappedData);

  return mappedData;
}

function addCustomData(eventData, mappedData) {
  const autoMapEnabled = data.hasOwnProperty('autoMapCustomData') ? data.autoMapCustomData : true; // To avoid a breaking change.

  if (autoMapEnabled) {
    let currencyFromItems = '';
    let valueFromItems = 0;

    if (eventData.items && eventData.items[0]) {
      mappedData.custom.product_context = [];
      mappedData.custom.content_type = 'product';
      currencyFromItems = eventData.items[0].currency;
      mappedData.custom.num_items = eventData.items.length;

      if (!eventData.items[1]) {
        if (eventData.items[0].item_name)
          mappedData.custom.content_name = eventData.items[0].item_name;
        if (eventData.items[0].item_category)
          mappedData.custom.content_category = eventData.items[0].item_category;
        if (eventData.items[0].item_id) mappedData.custom.content_ids = eventData.items[0].item_id;

        if (eventData.items[0].price) {
          mappedData.custom.value = eventData.items[0].quantity
            ? eventData.items[0].quantity * eventData.items[0].price
            : eventData.items[0].price;
        }
      }

      eventData.items.forEach((d) => {
        const content = {};
        if (d.item_id) content.id = makeString(d.item_id);
        if (d.item_name) content.content_name = d.item_name;
        if (d.quantity) content.quantity = d.quantity;

        if (d.price) {
          content.item_price = makeNumber(d.price);
          valueFromItems += d.quantity ? d.quantity * content.item_price : content.item_price;
        }

        mappedData.custom.product_context.push(content);
      });
    }

    const currency = eventData.currency || currencyFromItems;
    if (currency) mappedData.custom.currency = currency;

    const eventValue = eventData['x-ga-mp1-ev'] || eventData['x-ga-mp1-tr'] || eventData.value;
    let value = isValidValue(makeNumber(eventValue)) ? eventValue : undefined;
    if (!value) value = valueFromItems;
    if (!value && isValidValue(eventValue)) value = eventValue;
    if (value && mappedData.custom.currency) {
      mappedData.custom.order_value = getOrderValue(mappedData.custom.currency, value);
    }

    if (eventData.search_term) mappedData.custom.search_string = eventData.search_term;
    if (eventData.transaction_id) mappedData.custom.order_id = eventData.transaction_id;

    if (mappedData.event_name === 'purchase') {
      let currency = mappedData.custom.currency || 'USD';
      if (!mappedData.custom.order_value)
        mappedData.custom.order_value = getOrderValue(currency, value || 0);
    }
  }

  if (data.customDataList) {
    data.customDataList.forEach((d) => {
      if (isValidValue(d.value)) {
        mappedData.custom[d.name] = d.value;
      }
    });
  }

  return mappedData;
}

// Nextdoor expects the currency followed by the value with up to two decimal places (e.g. USD123.12).
function getOrderValue(currency, value) {
  const numericValue = makeNumber(value);
  return (
    currency +
    (isValidValue(numericValue) ? Math.round(numericValue * 100) / 100 : makeString(value))
  );
}

function addAppData(eventData, mappedData) {
  if (data.eventConversionType !== 'app') return mappedData;
  const autoMapEnabled = data.hasOwnProperty('autoMapAppData') ? data.autoMapAppData : true; // To avoid a breaking change.

  const appData = eventData.app || {};
  mappedData.app = {};

  const appId = data.appId || (autoMapEnabled ? appData.app_id : undefined);
  if (appId) mappedData.app.app_id = appId;

  if (autoMapEnabled) {
    // 'false' means that the user opted out of tracking, so it must be sent.
    const appTrackingEnabled = isValidValue(appData.app_tracking_enabled)
      ? appData.app_tracking_enabled
      : eventData.app_tracking_enabled;
    if (isValidValue(appTrackingEnabled)) mappedData.app.app_tracking_enabled = appTrackingEnabled;

    const platform = appData.platform || eventData.platform;
    if (platform) mappedData.app.platform = platform;

    const appVersion = appData.app_version || eventData.app_version;
    if (appVersion) mappedData.app.app_version = appVersion;
  }

  if (data.appDataList) {
    data.appDataList.forEach((d) => {
      if (isValidValue(d.value)) {
        mappedData.app[d.name] = d.value;
      }
    });
  }

  mappedData.app.app_tracking_enabled = toBoolean(mappedData.app.app_tracking_enabled);

  return mappedData;
}

function addServerData(eventData, mappedData) {
  const autoMapEnabled = data.hasOwnProperty('autoMapServerData') ? data.autoMapServerData : true; // To avoid a breaking change.

  mappedData.event_name = getEventName(eventData, data);
  mappedData.action_source = data.eventConversionType;
  mappedData.data_source_id = data.pixelId || (autoMapEnabled ? eventData.pixel_id : undefined);
  mappedData.partner_id = 'stapeio_gtm';

  const testEvent = (autoMapEnabled ? eventData.test_event : undefined) || data.testEvent;
  if (testEvent) mappedData.test_event = testEvent;

  if (autoMapEnabled) {
    mappedData.event_time_epoch = Math.floor(getTimestampMillis() / 1000);

    if (data.eventConversionType === 'website') mappedData.action_source_url = getUrl(eventData);

    const eventId = eventData.event_id || eventData.transaction_id;
    if (eventId) mappedData.event_id = eventId;
  }

  if (data.serverDataList) {
    const integerNames = [
      'event_time_epoch',
      'restricted_data_usage',
      'restricted_data_usage_country',
      'restricted_data_usage_state'
    ];

    // Nextdoor deprecated event_time, so its value is sent as event_time_epoch.
    data.serverDataList.forEach((d) => {
      if (d.name !== 'event_time') return;
      const eventTimeEpoch = convertISOToEpochSeconds(d.value);
      if (isValidValue(eventTimeEpoch)) mappedData.event_time_epoch = eventTimeEpoch;
    });

    data.serverDataList.forEach((d) => {
      if (d.name === 'event_time') return; // Already sent as event_time_epoch.
      if (d.name === 'delivery_optimization') return; // Field removed from UI but may still exist in unsynced tags.
      if (isValidValue(d.value)) {
        if (integerNames.indexOf(d.name) !== -1) {
          mappedData[d.name] = makeInteger(d.value);
        } else {
          mappedData[d.name] = d.value;
        }
      }
    });
  }

  return mappedData;
}

function hashData(value, normalize) {
  if (!value) return value;

  const type = getType(value);

  if (value === 'undefined' || value === 'null') return undefined;

  if (type === 'array') {
    return value.map((val) => hashData(val, normalize));
  }

  if (type === 'object') {
    return Object.keys(value).reduce((acc, val) => {
      acc[val] = hashData(value[val], normalize);
      return acc;
    }, {});
  }

  if (isHashed(value)) return value;

  const normalizedValue = normalize(makeString(value));
  if (!normalizedValue) return undefined;

  return sha256Sync(normalizedValue, {
    outputEncoding: 'hex'
  });
}

function hashDataIfNeeded(mappedData) {
  const fieldsToHash = {
    email: normalizeLowercase,
    phone_number: normalizePhone,
    first_name: normalizeLowercase,
    last_name: normalizeLowercase,
    date_of_birth: onlyDigits,
    street_address: normalizeLowercase,
    city: normalizeCity,
    state: normalizeLowercase,
    zip_code: normalizeZip,
    country: normalizeLowercase,
    gender: normalizeLowercase,
    external_id: normalizeLowercase
  };
  for (let key in mappedData.customer) {
    if (fieldsToHash[key]) {
      mappedData.customer[key] = hashData(mappedData.customer[key], fieldsToHash[key]);
    }
  }
  return mappedData;
}

function addUserData(eventData, mappedData) {
  const autoMapEnabled = data.hasOwnProperty('autoMapUserData') ? data.autoMapUserData : true; // To avoid a breaking change.

  mappedData.customer.data_source_id = mappedData.data_source_id;

  if (autoMapEnabled) {
    const user_data = eventData.user_data || {};

    let address = user_data.address || {};
    const addressType = getType(user_data.address);
    if (addressType === 'object' || addressType === 'array') {
      address = user_data.address[0] || user_data.address;
    }

    const click_id = getClickId();
    if (click_id) mappedData.customer.click_id = click_id;

    const email =
      eventData.email ||
      user_data.email_address ||
      user_data.email ||
      user_data.sha256_email_address;
    if (email) mappedData.customer.email = email;

    const phone = eventData.phone || user_data.phone_number || user_data.sha256_phone_number;
    if (phone) mappedData.customer.phone_number = phone;

    const lastName =
      eventData.lastName ||
      eventData.LastName ||
      eventData.nameLast ||
      eventData.last_name ||
      user_data.last_name ||
      address.last_name ||
      address.sha256_last_name;
    if (lastName) mappedData.customer.last_name = lastName;

    const firstName =
      eventData.firstName ||
      eventData.FirstName ||
      eventData.nameFirst ||
      eventData.first_name ||
      user_data.first_name ||
      address.first_name ||
      address.sha256_first_name;
    if (firstName) mappedData.customer.first_name = firstName;

    if (eventData.date_of_birth) mappedData.customer.date_of_birth = eventData.date_of_birth;

    const streetAddress = eventData.street_address || address.street_address || address.street;
    if (streetAddress) mappedData.customer.street_address = streetAddress;

    const city = eventData.city || address.city;
    if (city) mappedData.customer.city = city;

    const state = eventData.state || eventData.region || user_data.region || address.region;
    if (state) mappedData.customer.state = state;

    const zip =
      eventData.zip || eventData.postal_code || user_data.postal_code || address.postal_code;
    if (zip) mappedData.customer.zip_code = zip;

    const countryCode =
      eventData.countryCode || eventData.country || user_data.country || address.country;
    if (countryCode) mappedData.customer.country = countryCode;

    const externalId = eventData.external_id || eventData.user_id || eventData.userId;
    if (externalId) mappedData.customer.external_id = externalId;

    if (eventData.ip_override) {
      mappedData.customer.client_ip_address = eventData.ip_override
        .split(' ')
        .join('')
        .split(',')[0];
    }

    if (eventData.user_agent) mappedData.customer.client_user_agent = eventData.user_agent;
  }

  if (data.userDataList) {
    data.userDataList.forEach((d) => {
      if (isValidValue(d.value)) {
        mappedData.customer[d.name] = d.value;
      }
    });
  }

  return mappedData;
}

function getClickId() {
  if (eventData.click_id) return eventData.click_id;
  const parsedUrl = parseUrl(getUrl(eventData));
  if (parsedUrl && parsedUrl.searchParams.ndclid) {
    return parsedUrl.searchParams.ndclid;
  }
  return (
    getCookieValues('ndclid')[0] || // Nextdoor Pixel (JS) cookie
    commonCookie.ndclid ||
    getCookieValues('_ndclid')[0] || // sGTM cookie
    commonCookie._ndclid
  );
}

function setClickIdCookieIfNeeded(data, eventData, clickId) {
  if (data.notSetClickID || !clickId) return;

  const expirationInDays = makeInteger(data.cookieExpiration) || 365;
  setCookie('_ndclid', clickId, {
    domain: getCookieDomain(data.cookieDomain, eventData),
    path: '/',
    samesite: data.cookieSameSite || 'Lax',
    secure: true,
    'max-age': 60 * 60 * 24 * expirationInDays,
    httpOnly: isUIFieldTrue(data.useHttpOnlyCookie)
  });
}

/*==============================================================================
  Helpers
==============================================================================*/

function getUrl(eventData) {
  return eventData.page_location || getRequestHeader('referer');
}

function shouldExitEarly(data, eventData) {
  if (!isConsentGivenOrNotRequired(data, eventData)) return true;

  const url = getUrl(eventData);
  if (url && url.lastIndexOf('https://gtm-msr.appspot.com/', 0) === 0) return true;

  return false;
}

function getCookieDomain(cookieDomain, eventData) {
  return !cookieDomain || cookieDomain === 'auto'
    ? computeEffectiveTldPlusOne(eventData.page_location || getRequestHeader('referer')) || 'auto'
    : cookieDomain;
}

function isUIFieldTrue(field) {
  return [true, 'true'].indexOf(field) !== -1;
}

function toBoolean(value) {
  if ([true, 'true', 1, '1'].indexOf(value) !== -1) return true;
  if ([false, 'false', 0, '0'].indexOf(value) !== -1) return false;
  return value;
}

function normalizeLowercase(value) {
  return value.trim().toLowerCase();
}

function onlyDigits(value) {
  return value
    .split('')
    .filter((char) => '0123456789'.indexOf(char) !== -1)
    .join('');
}

// Nextdoor expects exactly ten digits, without the country code.
function normalizePhone(value) {
  return onlyDigits(value).slice(-10);
}

// Nextdoor expects no special characters or spaces.
function normalizeCity(value) {
  const city = normalizeLowercase(value);
  const specialCharsRegex = createRegex('[\\s\\p{Z}\\p{P}\\p{S}]', 'g');
  return specialCharsRegex ? city.replace(specialCharsRegex, '') : city;
}

// Nextdoor expects only the first 5 digits of U.S. ZIP codes.
function normalizeZip(value) {
  const zip = normalizeLowercase(value);
  return zip.match('^[0-9]{5}[- ]?[0-9]{4}$') !== null ? zip.slice(0, 5) : zip;
}

// Returns undefined if the value isn't a valid ISO 8601 date. Dates without a timezone are read as UTC.
function convertISOToEpochSeconds(value) {
  const parts = makeString(value)
    .trim()
    .match(
      '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:[.,][0-9]+)?)?(?:[Zz]|([+-])([0-9]{2}):?([0-9]{2}))?)?$'
    );
  if (!parts) return;

  const toNumber = (part) => (part ? makeNumber(part) : 0);
  const month = toNumber(parts[2]);
  const day = toNumber(parts[3]);
  const hours = toNumber(parts[4]);
  const minutes = toNumber(parts[5]);
  const seconds = toNumber(parts[6]);
  if (month < 1 || month > 12 || day < 1 || day > 31) return;
  if (hours > 24 || minutes > 59 || seconds > 60) return;

  // The year starts in March, so that the leap day is the last day of the year.
  const year = toNumber(parts[1]) - (month < 3 ? 1 : 0);
  const dayOfYear = Math.floor((153 * (month + (month < 3 ? 9 : -3)) + 2) / 5) + day - 1;
  // GTM reads 'a - b + c' as 'a - (b + c)', so the subtraction comes last.
  const leapDays = Math.floor(year / 4) + Math.floor(year / 400) - Math.floor(year / 100);
  const daysSinceEpoch = year * 365 + leapDays + dayOfYear - 719468;

  const offsetInSeconds = (toNumber(parts[8]) * 60 + toNumber(parts[9])) * 60;
  return (
    daysSinceEpoch * 86400 +
    hours * 3600 +
    minutes * 60 +
    seconds -
    (parts[7] === '-' ? -offsetInSeconds : offsetInSeconds)
  );
}

function isHashed(value) {
  if (!value) {
    return false;
  }

  return makeString(value).match('^[A-Fa-f0-9]{64}$') !== null;
}

function isValidValue(value) {
  const valueType = getType(value);
  if (valueType === 'null' || valueType === 'undefined' || value !== value) return false;
  return value !== '' && value !== 'undefined' && value !== 'null';
}

function isConsentGivenOrNotRequired(data, eventData) {
  if (data.adStorageConsent !== 'required') return true;
  if (eventData.consent_state) return !!eventData.consent_state.ad_storage;
  const xGaGcs = eventData['x-ga-gcs'] || ''; // x-ga-gcs is a string like "G110"
  return xGaGcs[2] === '1';
}
