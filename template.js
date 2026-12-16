const JSON = require('JSON');
const Math = require('Math');
const Object = require('Object');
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

if (!isConsentGivenOrNotRequired()) {
  return data.gtmOnSuccess();
}

const url = eventData.page_location || getRequestHeader('referer');
if (url && url.lastIndexOf('https://gtm-msr.appspot.com/', 0) === 0) {
  return data.gtmOnSuccess();
}

const commonCookie = eventData.common_cookie || {};

sendTrackRequest(mapEvent(eventData, data));

if (data.useOptimisticScenario) {
  data.gtmOnSuccess();
}

/*==============================================================================
  Vendor related functions
==============================================================================*/

function sendTrackRequest(mappedEvent) {
  const postBody = mappedEvent;
  const postUrl = getPostUrl();
  const cookieOptions = {
    domain: 'auto',
    path: '/',
    samesite: 'Lax',
    secure: true,
    'max-age': 31536000, // 1 year
    httpOnly: !!data.useHttpOnlyCookie
  };

  if (mappedEvent.customer.click_id && !data.notSetClickID) {
    setCookie('_ndclid', mappedEvent.customer.click_id, cookieOptions);
  }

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
    let eventName = eventData.event_name;

    let gaToEventName = {
      page_view: 'custom_conversion_1',
      'gtm.dom': 'custom_conversion_1',
      purchase: 'purchase',
      'gtm4wp.orderCompletedEEC': 'purchase'
    };

    if (!gaToEventName[eventName]) {
      return 'other';
    }

    return gaToEventName[eventName];
  }

  return data.eventType === 'standard' ? data.eventNameStandard : data.eventNameCustom;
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
  let currencyFromItems = '';
  let valueFromItems = 0;

  if (eventData.items && eventData.items[0]) {
    //mappedData.custom.contents = [];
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

    const itemIdKey = data.itemIdKey ? data.itemIdKey : 'item_id';
    eventData.items.forEach((d, i) => {
      let content = {};
      if (d[itemIdKey]) content.id = d[itemIdKey];
      if (d.quantity) content.quantity = d.quantity;
      if (d.delivery_category) content.delivery_category = d.delivery_category;

      if (d.price) {
        content.item_price = makeNumber(d.price);
        valueFromItems += d.quantity ? d.quantity * content.item_price : content.item_price;
      }

      //mappedData.custom.contents.push(content);
    });
  }

  const currency = eventData.currency || currencyFromItems;
  if (currency) mappedData.custom.currency = currency;

  const value =
    eventData['x-ga-mp1-ev'] || eventData['x-ga-mp1-tr'] || eventData.value || valueFromItems;
  if (value && mappedData.custom.currency) {
    mappedData.custom.order_value = mappedData.custom.currency + value;
  }

  if (eventData.search_term) mappedData.custom.search_string = eventData.search_term;
  if (eventData.transaction_id) mappedData.custom.order_id = eventData.transaction_id;

  if (mappedData.event_name === 'purchase') {
    let currency = mappedData.custom.currency || 'USD';
    if (!mappedData.custom.order_value)
      mappedData.custom.order_value = currency + (valueFromItems ? valueFromItems : 0);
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

function addAppData(eventData, mappedData) {
  if (data.eventConversionType !== 'app') return mappedData;
  const appData = eventData.app || {};
  mappedData.app = {};

  const appId = data.appId || appData.app_id;
  if (appId) mappedData.app.app_id = appId;

  const appTrackingEnabled = appData.app_tracking_enabled || eventData.app_tracking_enabled;
  if (appTrackingEnabled) mappedData.app.app_tracking_enabled = appTrackingEnabled;

  const platform = appData.platform || eventData.platform;
  if (platform) mappedData.app.platform = platform;

  const appVersion = appData.app_version || eventData.app_version;
  if (appVersion) mappedData.app.app_version = appVersion;

  if (data.appDataList) {
    data.appDataList.forEach((d) => {
      if (isValidValue(d.value)) {
        mappedData.app[d.name] = d.value;
      }
    });
  }

  return mappedData;
}

function addServerData(eventData, mappedData) {
  mappedData.event_name = getEventName(eventData, data);
  const timestampInMillis = getTimestampMillis();
  mappedData.event_time = convertTimestampToISO(timestampInMillis);
  mappedData.event_time_epoch = makeInteger(timestampInMillis / 1000);
  mappedData.action_source = data.eventConversionType;
  mappedData.data_source_id = data.pixelId;
  mappedData.client_id = data.clientId;
  mappedData.partner_id = 'stapeio_gtm';

  const testEvent = eventData.test_event || data.testEvent;
  if (testEvent) mappedData.test_event = testEvent;

  if (data.eventConversionType === 'website')
    mappedData.action_source_url = eventData.page_location || getRequestHeader('referer');

  const eventId = eventData.event_id || eventData.transaction_id;
  if (eventId) mappedData.event_id = eventId;

  if (data.serverDataList) {
    const restrictedDatUsageNames = [
      'restricted_data_usage',
      'restricted_data_usage_country',
      'restricted_data_usage_state'
    ];
    data.serverDataList.forEach((d) => {
      if (d.name === 'delivery_optimization') return; // Field removed from UI but may still exist in unsynced tags.
      if (isValidValue(d.value)) {
        if (restrictedDatUsageNames.indexOf(d.name) !== -1) {
          mappedData[d.name] = makeInteger(d.value);
        } else {
          mappedData[d.name] = d.value;
        }
      }
    });
  }

  return mappedData;
}

function hashData(value) {
  if (!value) return value;

  const type = getType(value);

  if (value === 'undefined' || value === 'null') return undefined;

  if (type === 'array') {
    return value.map((val) => hashData(val));
  }

  if (type === 'object') {
    return Object.keys(value).reduce((acc, val) => {
      acc[val] = hashData(value[val]);
      return acc;
    }, {});
  }

  if (isHashed(value)) return value;

  return sha256Sync(makeString(value).trim().toLowerCase(), {
    outputEncoding: 'hex'
  });
}

function hashDataIfNeeded(mappedData) {
  const fieldsToHash = [
    'email',
    'phone_number',
    'first_name',
    'last_name',
    'date_of_birth',
    'street_address',
    'city',
    'state',
    'zip_code',
    'country',
    'gender',
    'external_id'
  ];
  for (let key in mappedData.customer) {
    if (fieldsToHash.indexOf(key) !== -1) {
      mappedData.customer[key] = hashData(mappedData.customer[key]);
    }
  }
  return mappedData;
}

function addUserData(eventData, mappedData) {
  const user_data = eventData.user_data || {};

  let address = user_data.address || {};
  const addressType = getType(user_data.address);
  if (addressType === 'object' || addressType === 'array') {
    address = user_data.address[0] || user_data.address;
  }

  const click_id = getClickId();
  if (click_id) mappedData.customer.click_id = click_id;

  mappedData.customer.pixel_id = data.pixelId || eventData.pixel_id;

  const email =
    eventData.email || user_data.email_address || user_data.email || user_data.sha256_email_address;
  if (email) mappedData.customer.email = email;

  const phone = eventData.phone || user_data.phone_number || user_data.sha256_phone_number;
  if (phone) mappedData.customer.phone_number = phone;

  const lastName =
    eventData.lastName ||
    eventData.LastName ||
    eventData.nameLast ||
    eventData.last_name ||
    user_data.last_name ||
    address.sha256_last_name;
  if (lastName) mappedData.customer.ln = lastName;

  const firstName =
    eventData.firstName ||
    eventData.FirstName ||
    eventData.nameFirst ||
    eventData.first_name ||
    user_data.first_name ||
    address.sha256_first_name;
  if (firstName) mappedData.customer.fn = firstName;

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
    mappedData.customer.client_ip_address = eventData.ip_override.split(' ').join('').split(',')[0];
  }

  if (eventData.user_agent) mappedData.customer.client_user_agent = eventData.user_agent;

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
  const parsedUrl = parseUrl(url);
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

/*==============================================================================
  Helpers
==============================================================================*/

function convertTimestampToISO(timestamp) {
  const leapYear = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  const nonLeapYear = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

  const secToMs = (s) => s * 1000;
  const minToMs = (m) => m * secToMs(60);
  const hoursToMs = (h) => h * minToMs(60);
  const daysToMs = (d) => d * hoursToMs(24);
  const padStart = (value, length) => {
    let result = makeString(value);
    while (result.length < length) {
      result = '0' + result;
    }
    return result;
  };

  const fourYearsInMs = daysToMs(365 * 4 + 1);
  let year = 1970 + Math.floor(timestamp / fourYearsInMs) * 4;
  timestamp = timestamp % fourYearsInMs;

  while (true) {
    const isLeapYear = year % 4 === 0;
    const nextTimestamp = timestamp - daysToMs(isLeapYear ? 366 : 365);
    if (nextTimestamp < 0) {
      break;
    }
    timestamp = nextTimestamp;
    year = year + 1;
  }

  const daysByMonth = year % 4 === 0 ? leapYear : nonLeapYear;

  let month = 0;
  for (let i = 0; i < daysByMonth.length; i++) {
    const msInThisMonth = daysToMs(daysByMonth[i]);
    if (timestamp > msInThisMonth) {
      timestamp = timestamp - msInThisMonth;
    } else {
      month = i + 1;
      break;
    }
  }
  const date = Math.ceil(timestamp / daysToMs(1));
  timestamp = timestamp - daysToMs(date - 1);
  const hours = Math.floor(timestamp / hoursToMs(1));
  timestamp = timestamp - hoursToMs(hours);
  const minutes = Math.floor(timestamp / minToMs(1));
  timestamp = timestamp - minToMs(minutes);
  const sec = Math.floor(timestamp / secToMs(1));
  timestamp = timestamp - secToMs(sec);

  return (
    year +
    '-' +
    padStart(month, 2) +
    '-' +
    padStart(date, 2) +
    'T' +
    padStart(hours, 2) +
    ':' +
    padStart(minutes, 2) +
    ':' +
    padStart(sec, 2) +
    'Z'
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
  return valueType !== 'null' && valueType !== 'undefined' && value !== '' && value === value;
}

function isConsentGivenOrNotRequired() {
  if (data.adStorageConsent !== 'required') return true;
  if (eventData.consent_state) return !!eventData.consent_state.ad_storage;
  const xGaGcs = eventData['x-ga-gcs'] || ''; // x-ga-gcs is a string like "G110"
  return xGaGcs[2] === '1';
}
