use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::Deserialize;
use std::{collections::HashMap, env, time::Duration};
use crate::{ctt::{Quote, PAIRS}, credentials::OandaCredentials};

#[derive(Clone)] pub struct Oanda { client:Client, base:String, token:String, account:String }
#[derive(Deserialize)] struct PricingResponse { prices:Vec<Price> }
#[derive(Deserialize)] struct Price { instrument:String, bids:Vec<Book>, asks:Vec<Book>, time:String, #[serde(default)] tradeable:Option<bool> }
#[derive(Deserialize)] struct Book { price:String }
#[derive(Deserialize)] struct AccountResponse { account:Account, #[serde(rename="lastTransactionID")] last_transaction_id:String }
#[derive(Deserialize)] struct Account { balance:String, currency:String, #[serde(rename="marginAvailable")] margin_available:String }
#[derive(Clone, Debug)] pub struct AccountSnapshot { pub balance:f64, pub currency:String, pub margin_available:f64, pub last_transaction_id:String }
#[derive(Deserialize)] struct InstrumentsResponse { instruments:Vec<Instrument> }
#[derive(Deserialize)] struct Instrument { name:String, #[serde(rename="marginRate")] margin_rate:String, #[serde(rename="maximumOrderUnits")] maximum_order_units:String, #[serde(rename="minimumTradeSize")] minimum_trade_size:String, #[serde(rename="tradeUnitsPrecision")] trade_units_precision:u32 }
#[derive(Clone, Debug)] pub struct InstrumentSpec { pub margin_rate:f64, pub maximum_order_units:f64, pub minimum_trade_size:f64, pub trade_units_precision:u32 }
impl Oanda {
 pub fn from_env()->Result<Self>{
  let credentials=OandaCredentials{
   access_token:env::var("OANDA_ACCESS_TOKEN").context("OANDA_ACCESS_TOKEN is missing")?,
   account_id:env::var("OANDA_ACCOUNT_ID").context("OANDA_ACCOUNT_ID is missing")?,
   environment:env::var("OANDA_ENVIRONMENT").unwrap_or_else(|_|"practice".into()),
  };
  Self::from_credentials(&credentials)
 }
 pub fn from_credentials(credentials:&OandaCredentials)->Result<Self>{
  credentials.validate()?;
  let base=match credentials.environment.as_str(){
   "practice"=>"https://api-fxpractice.oanda.com/v3",
   "live"=>"https://api-fxtrade.oanda.com/v3",
   _=>bail!("OANDA_ENVIRONMENT must be practice or live"),
  }.to_string();
  Ok(Self{
   client:Client::builder().connect_timeout(Duration::from_secs(8)).timeout(Duration::from_secs(30)).pool_idle_timeout(Duration::from_secs(90)).tcp_keepalive(Duration::from_secs(30)).build()?,
   base,token:credentials.access_token.clone(),account:credentials.account_id.clone(),
  })
 }
 pub fn account_id(&self) -> &str { &self.account }
 fn req(&self)->reqwest::RequestBuilder {self.client.get(format!("{}/accounts/{}/summary",self.base,self.account)).bearer_auth(&self.token)}
 pub async fn quotes(&self)->Result<HashMap<String,Quote>> {let url=format!("{}/accounts/{}/pricing",self.base,self.account);let r=self.client.get(url).bearer_auth(&self.token).query(&[("instruments",PAIRS.join(","))]).send().await?;if !r.status().is_success(){bail!("OANDA pricing HTTP {}: {}",r.status(),r.text().await.unwrap_or_default());}let data:PricingResponse=r.json().await?;let mut out=HashMap::new();for p in data.prices {if p.tradeable==Some(false){continue;}if let (Some(b),Some(a))=(p.bids.first(),p.asks.first()){let time=DateTime::parse_from_rfc3339(&p.time)?.with_timezone(&Utc);out.insert(p.instrument.clone(),Quote{instrument:p.instrument,bid:b.price.parse()?,ask:a.price.parse()?,time});}}Ok(out)}
 pub async fn account(&self)->Result<AccountSnapshot>{
  let r=self.req().send().await?;
  if !r.status().is_success(){bail!("OANDA account HTTP {}: {}",r.status(),r.text().await.unwrap_or_default());}
  let d:AccountResponse=r.json().await?;
  let balance=d.account.balance.parse::<f64>().context("invalid OANDA account balance")?;
  let margin_available=d.account.margin_available.parse::<f64>().context("invalid OANDA marginAvailable")?;
  anyhow::ensure!(balance.is_finite() && balance>0.0, "OANDA account balance is not positive and finite");
  anyhow::ensure!(margin_available.is_finite() && margin_available>=0.0, "OANDA available margin is invalid");
  Ok(AccountSnapshot{balance,currency:d.account.currency,margin_available,last_transaction_id:d.last_transaction_id})
 }
 pub async fn instruments(&self)->Result<HashMap<String,InstrumentSpec>>{
  let url=format!("{}/accounts/{}/instruments",self.base,self.account);
  let r=self.client.get(url).bearer_auth(&self.token).query(&[("instruments",PAIRS.join(","))]).send().await?;
  if !r.status().is_success(){bail!("OANDA account instruments HTTP {}: {}",r.status(),r.text().await.unwrap_or_default());}
  let data:InstrumentsResponse=r.json().await?;
  let mut out=HashMap::new();
  for item in data.instruments {
   let spec=InstrumentSpec{
    margin_rate:item.margin_rate.parse::<f64>().context("invalid instrument marginRate")?,
    maximum_order_units:item.maximum_order_units.parse::<f64>().context("invalid instrument maximumOrderUnits")?,
    minimum_trade_size:item.minimum_trade_size.parse::<f64>().context("invalid instrument minimumTradeSize")?,
    trade_units_precision:item.trade_units_precision,
   };
   anyhow::ensure!(spec.margin_rate.is_finite() && spec.margin_rate>0.0, "invalid margin rate for {}",item.name);
   anyhow::ensure!(spec.maximum_order_units.is_finite() && spec.maximum_order_units>=1.0, "invalid maximum order units for {}",item.name);
   anyhow::ensure!(spec.minimum_trade_size.is_finite() && spec.minimum_trade_size>0.0, "invalid minimum trade size for {}",item.name);
   out.insert(item.name,spec);
  }
  Ok(out)
 }
 pub async fn candles(&self,pair:&str,count:usize)->Result<Vec<f64>> {
  let url=format!("{}/instruments/{}/candles",self.base,pair);
  const MAX_ATTEMPTS:u32=5;
  for attempt in 1..=MAX_ATTEMPTS {
   let response=self.client.get(&url).bearer_auth(&self.token)
    .query(&[("count",count.to_string()),("granularity","S30".into()),("price","M".into())])
    .send().await;
   match response {
    Ok(r) if r.status().is_success() => {
     let v:serde_json::Value=r.json().await.context("decode OANDA candle response")?;
     let rows=v["candles"].as_array().context("OANDA candle response missing candles array")?;
     let mut out=Vec::with_capacity(rows.len());
     for c in rows { if c["complete"].as_bool().unwrap_or(false) {
      if let Some(value)=c["mid"]["c"].as_str(){out.push(value.parse::<f64>().context("invalid candle close")?);}
     }}
     anyhow::ensure!(!out.is_empty(),"OANDA returned no complete candles for {pair}");
     return Ok(out);
    },
    Ok(r) => {
     let status=r.status();
     let retryable=status.as_u16()==408 || status.as_u16()==429 || status.is_server_error();
     let retry_after=r.headers().get(reqwest::header::RETRY_AFTER).and_then(|h|h.to_str().ok()).and_then(|s|s.parse::<u64>().ok());
     let body=r.text().await.unwrap_or_default();
     if !retryable || attempt==MAX_ATTEMPTS { bail!("OANDA candles HTTP {status} for {pair} after {attempt}/{MAX_ATTEMPTS} attempts: {}",body.chars().take(300).collect::<String>()); }
     let delay=retry_after.map(|seconds|Duration::from_secs(seconds.min(120))).unwrap_or_else(||Duration::from_secs((1u64 << (attempt-1)).min(16)));
     tracing::warn!("OANDA candle request transient HTTP {status} for {pair}; retry {}/{} in {}s",attempt+1,MAX_ATTEMPTS,delay.as_secs());
     tokio::time::sleep(delay).await;
    },
    Err(e) => {
     if attempt==MAX_ATTEMPTS { bail!("OANDA candles network/timeout error for {pair} after {attempt}/{MAX_ATTEMPTS} attempts: {e}"); }
     let delay=Duration::from_secs((1u64 << (attempt-1)).min(16));
     tracing::warn!("OANDA candle request network/timeout for {pair}; retry {}/{} in {}s: {e}",attempt+1,MAX_ATTEMPTS,delay.as_secs());
     tokio::time::sleep(delay).await;
    }
   }
  }
  bail!("OANDA candle retry loop exhausted for {pair}")
 }
 pub async fn market_order_report(&self,pair:&str,units:i64,sl:f64,tp:f64,precision:usize)->Result<FillReport>{
  anyhow::ensure!(units != 0, "market order units must be non-zero");
  anyhow::ensure!(sl.is_finite() && tp.is_finite() && sl > 0.0 && tp > 0.0, "stop-loss and take-profit prices must be finite and positive");
  if units > 0 { anyhow::ensure!(sl < tp, "BUY order requires stop-loss below take-profit"); }
  else { anyhow::ensure!(tp < sl, "SELL order requires take-profit below stop-loss"); }
  let url=format!("{}/accounts/{}/orders",self.base,self.account);
  let body=serde_json::json!({"order":{"type":"MARKET","instrument":pair,"units":units.to_string(),"timeInForce":"FOK","positionFill":"OPEN_ONLY","stopLossOnFill":{"price":format!("{sl:.precision$}")},"takeProfitOnFill":{"price":format!("{tp:.precision$}")}}});
  let r=self.client.post(url).bearer_auth(&self.token).json(&body).send().await?;
  let status=r.status();let text=r.text().await.unwrap_or_default();
  if !status.is_success(){bail!("OANDA order HTTP {status}: {text}");}
  let v:serde_json::Value=serde_json::from_str(&text)?;
  let fill=&v["orderFillTransaction"];
  let transaction_id=fill["id"].as_str().context("OANDA response did not contain an orderFillTransaction; order is not counted as filled")?.to_string();
  let trade_id=fill["tradeOpened"]["tradeID"].as_str().context("OANDA fill did not open a new trade; inspect broker state before any retry")?.to_string();
  let parse_num=|x:&serde_json::Value|x.as_str().and_then(|s|s.parse::<f64>().ok()).or_else(||x.as_f64());
  let fill_price=parse_num(&fill["price"]).context("OANDA fill transaction missing price")?;
  let filled_units=parse_num(&fill["units"]).context("OANDA fill transaction missing units")?;
  anyhow::ensure!(fill_price.is_finite() && fill_price > 0.0, "OANDA returned an invalid fill price");
  anyhow::ensure!((filled_units - units as f64).abs() < 1e-8, "FOK order fill quantity does not match requested units: requested={units}, filled={filled_units}");
  Ok(FillReport{transaction_id,trade_id,fill_price:Some(fill_price),filled_units:Some(filled_units),realized_pl:parse_num(&fill["pl"])})
 }
 pub async fn market_order(&self,pair:&str,units:i64,sl:f64,tp:f64,precision:usize)->Result<String>{
  Ok(self.market_order_report(pair,units,sl,tp,precision).await?.transaction_id)
 }
}


/// Broker-reported position. Units are signed by side, and are never inferred
/// from local strategy state.
#[derive(Clone, Debug, Default)]
pub struct BrokerPosition {
    pub instrument: String,
    pub long_units: f64,
    pub short_units: f64,
    pub long_average_price: f64,
    pub short_average_price: f64,
    pub unrealized_pl: f64,
}
impl BrokerPosition {
    pub fn net_units(&self) -> f64 { self.long_units + self.short_units }
    pub fn is_open(&self) -> bool { self.long_units.abs() > 0.0 || self.short_units.abs() > 0.0 }
}

#[derive(Clone, Debug, Default)]
pub struct FillReport {
    pub transaction_id: String,
    pub trade_id: String,
    pub fill_price: Option<f64>,
    pub filled_units: Option<f64>,
    pub realized_pl: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct BrokerTrade {
    pub id: String,
    pub instrument: String,
    pub current_units: f64,
    pub entry_price: f64,
    pub open_time: DateTime<Utc>,
    pub unrealized_pl: f64,
    /// Broker-confirmed attached stop-loss. A missing value means that the
    /// trade's downside risk cannot be quantified for portfolio gating.
    pub stop_loss_price: Option<f64>,
}

#[derive(Clone, Debug, Default)]
pub struct CloseReport {
    pub transaction_id: String,
    pub fill_price: Option<f64>,
    pub closed_units: Option<f64>,
    pub realized_pl: Option<f64>,
}

#[derive(Clone, Debug, Default)]
pub struct TransactionUpdates {
    pub transactions: Vec<serde_json::Value>,
    pub last_transaction_id: String,
}

impl Oanda {
    /// Fetch authoritative open positions. A failed request is an error; callers
    /// must never interpret an API failure as an empty account.
    pub async fn open_positions(&self) -> Result<Vec<BrokerPosition>> {
        let url = format!("{}/accounts/{}/openPositions", self.base, self.account);
        let r = self.client.get(url).bearer_auth(&self.token).send().await?;
        if !r.status().is_success() {
            bail!("OANDA openPositions HTTP {}: {}", r.status(), r.text().await.unwrap_or_default());
        }
        let v: serde_json::Value = r.json().await?;
        let rows = v["positions"].as_array().context("OANDA response missing positions array")?;
        let mut out = Vec::new();
        for row in rows {
            let instrument = row["instrument"].as_str().unwrap_or_default().to_string();
            if instrument.is_empty() { continue; }
            let number = |v: &serde_json::Value| v.as_str().and_then(|x| x.parse::<f64>().ok()).or_else(|| v.as_f64()).unwrap_or(0.0);
            let long = &row["long"];
            let short = &row["short"];
            let p = BrokerPosition {
                instrument,
                long_units: number(&long["units"]),
                short_units: number(&short["units"]),
                long_average_price: number(&long["averagePrice"]),
                short_average_price: number(&short["averagePrice"]),
                unrealized_pl: number(&long["unrealizedPL"]) + number(&short["unrealizedPL"]),
            };
            if p.is_open() { out.push(p); }
        }
        Ok(out)
    }

    /// Close the requested side of a broker position. This is an explicit
    /// broker action and is intentionally not called on a transient data error.
    pub async fn close_position(&self, instrument: &str, long_units: Option<f64>, short_units: Option<f64>) -> Result<String> {
        let url = format!("{}/accounts/{}/positions/{}/close", self.base, self.account, instrument);
        let mut body = serde_json::Map::new();
        if let Some(n) = long_units { body.insert("longUnits".into(), serde_json::Value::String(if n <= 0.0 {"ALL".into()} else {format!("{n}")})); }
        if let Some(n) = short_units { body.insert("shortUnits".into(), serde_json::Value::String(if n <= 0.0 {"ALL".into()} else {format!("{}", n.abs())})); }
        if body.is_empty() { bail!("close_position requires a long or short side"); }
        let r = self.client.put(url).bearer_auth(&self.token).json(&body).send().await?;
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if !status.is_success() { bail!("OANDA close position HTTP {status}: {text}"); }
        let v: serde_json::Value = serde_json::from_str(&text)?;
        Ok(v["longOrderFillTransaction"]["id"].as_str()
            .or_else(|| v["shortOrderFillTransaction"]["id"].as_str())
            .unwrap_or("close-accepted").to_string())
    }


    /// Read broker-authoritative individual open trades for lifecycle management.
    pub async fn open_trades(&self) -> Result<Vec<BrokerTrade>> {
        let url = format!("{}/accounts/{}/openTrades", self.base, self.account);
        let r = self.client.get(url).bearer_auth(&self.token).send().await?;
        if !r.status().is_success() { bail!("OANDA openTrades HTTP {}: {}", r.status(), r.text().await.unwrap_or_default()); }
        let v: serde_json::Value = r.json().await?;
        let rows = v["trades"].as_array().context("OANDA response missing trades array")?;
        let number = |value: &serde_json::Value| value.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| value.as_f64()).unwrap_or(0.0);
        let mut out = Vec::new();
        for row in rows {
            let id = row["id"].as_str().unwrap_or_default().to_string();
            let instrument = row["instrument"].as_str().unwrap_or_default().to_string();
            let time = row["openTime"].as_str().context("OANDA open trade missing openTime")?;
            if id.is_empty() || instrument.is_empty() { continue; }
            // /openTrades returns TradeSummary: the attached stop is represented
            // by an ID, and in some responses the dependent-order ID is absent.
            // Fetch the individual Trade resource, which carries full dependent
            // order details, before declaring portfolio stop risk unknown.
            let detail = self.trade_details(&id).await.ok();
            let detail_trade = detail.as_ref().map(|v| &v["trade"]);
            let parse_price = |value: &serde_json::Value| {
                value.as_str().and_then(|s| s.parse::<f64>().ok())
                    .or_else(|| value.as_f64())
                    .filter(|v| v.is_finite() && *v > 0.0)
            };
            let nested_stop = parse_price(&row["stopLossOrder"]["price"])
                .or_else(|| detail_trade.and_then(|t| parse_price(&t["stopLossOrder"]["price"])))
                .or_else(|| detail_trade.and_then(|t| parse_price(&t["guaranteedStopLossOrder"]["price"])));
            let stop_order_id = row["stopLossOrderID"].as_str()
                .or_else(|| row["guaranteedStopLossOrderID"].as_str())
                .or_else(|| detail_trade.and_then(|t| t["stopLossOrder"]["id"].as_str()))
                .or_else(|| detail_trade.and_then(|t| t["guaranteedStopLossOrder"]["id"].as_str()));
            let stop_loss_price = match nested_stop {
                Some(price) => Some(price),
                None => match stop_order_id {
                    Some(order_id) => self.order_price(order_id).await.ok().flatten(),
                    None => None,
                },
            };
            out.push(BrokerTrade {
                id,
                instrument,
                current_units: number(&row["currentUnits"]),
                entry_price: number(&row["price"]),
                open_time: DateTime::parse_from_rfc3339(time)?.with_timezone(&Utc),
                unrealized_pl: number(&row["unrealizedPL"]),
                stop_loss_price,
            });
        }
        Ok(out)
    }

    /// Fetch the full Trade representation, including dependent protective orders.
    /// OANDA's /openTrades endpoint returns summaries, not the nested stop order.
    async fn trade_details(&self, trade_id: &str) -> Result<serde_json::Value> {
        let url = format!("{}/accounts/{}/trades/{}", self.base, self.account, trade_id);
        let response = self.client.get(url).bearer_auth(&self.token).send().await?;
        if !response.status().is_success() {
            bail!("OANDA trade details HTTP {}: {}", response.status(), response.text().await.unwrap_or_default());
        }
        let value: serde_json::Value = response.json().await?;
        anyhow::ensure!(value["trade"].is_object(), "OANDA trade details response missing trade object");
        Ok(value)
    }

    /// Resolve an attached stop/guaranteed-stop order from its broker ID.
    async fn order_price(&self, order_id: &str) -> Result<Option<f64>> {
        let url = format!("{}/accounts/{}/orders/{}", self.base, self.account, order_id);
        let response = self.client.get(url).bearer_auth(&self.token).send().await?;
        if !response.status().is_success() {
            bail!("OANDA order lookup HTTP {}: {}", response.status(), response.text().await.unwrap_or_default());
        }
        let value: serde_json::Value = response.json().await?;
        let price = value["order"]["price"].as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| value["order"]["price"].as_f64())
            .filter(|v| v.is_finite() && *v > 0.0);
        Ok(price)
    }

    /// Close one broker trade explicitly. Broker-side SL/TP orders are removed by
    /// OANDA as part of the trade close; a failed response is never treated as closed.
    pub async fn close_trade(&self, trade_id: &str) -> Result<CloseReport> {
        anyhow::ensure!(!trade_id.trim().is_empty(), "trade ID is required to close a trade");
        let url = format!("{}/accounts/{}/trades/{}/close", self.base, self.account, trade_id);
        let r = self.client.put(url).bearer_auth(&self.token).json(&serde_json::json!({"units":"ALL"})).send().await?;
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if !status.is_success() { bail!("OANDA close trade HTTP {status}: {text}"); }
        let v: serde_json::Value = serde_json::from_str(&text)?;
        let fill = &v["orderFillTransaction"];
        let transaction_id = fill["id"].as_str().context("OANDA close response missing orderFillTransaction ID")?.to_string();
        let parse_num = |x: &serde_json::Value| x.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| x.as_f64());
        Ok(CloseReport {
            transaction_id,
            fill_price: parse_num(&fill["price"]),
            closed_units: parse_num(&fill["units"]),
            realized_pl: parse_num(&fill["pl"]),
        })
    }


    /// Fetch every account transaction after the persisted cursor. This is the
    /// authoritative source for TP/SL fills, manual closes, order changes and P/L.
    pub async fn transactions_since(&self, transaction_id: &str) -> Result<TransactionUpdates> {
        anyhow::ensure!(!transaction_id.trim().is_empty(), "transaction cursor is required");
        let url = format!("{}/accounts/{}/transactions/sinceid", self.base, self.account);
        let r = self.client.get(url).bearer_auth(&self.token).query(&[("id", transaction_id)]).send().await?;
        if !r.status().is_success() { bail!("OANDA transactions/sinceid HTTP {}: {}", r.status(), r.text().await.unwrap_or_default()); }
        let v: serde_json::Value = r.json().await?;
        let transactions = v["transactions"].as_array().cloned().context("OANDA transaction response missing transactions array")?;
        let last_transaction_id = v["lastTransactionID"].as_str().context("OANDA transaction response missing lastTransactionID")?.to_string();
        Ok(TransactionUpdates { transactions, last_transaction_id })
    }

}
