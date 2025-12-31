use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Client {
    pub addr: SocketAddr,
    pub name: String,
}

// Data blocks
#[derive(Debug, Deserialize, Clone)]
#[serde(tag = "type", content = "data")]
pub enum RequestBlock {
    Login(ReqLogin),
    Forward(ReqMsg),
    Refresh,
}

#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", content = "data")]
pub enum ResponseBlock<'a> {
    Error(ResError<'a>),
    Forward(ResMsg),
    Login(Vec<Client>),
    Refresh(Vec<Client>),
}

// Base structs
#[derive(Debug, Deserialize, Clone)]
pub struct Request {
    pub data: RequestBlock,
}

#[derive(Debug, Serialize, Clone)]
pub struct Response<'a> {
    pub status: &'a str,
    pub data: ResponseBlock<'a>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ReqLogin {
    pub name: String,
}

#[derive(Debug, Serialize, Clone)]
pub struct ResError<'a> {
    pub kind: &'a str,
    pub msg: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ReqMsg {
    pub to: Client,
    pub msg: String,
}

#[derive(Debug, Serialize, Clone)]
pub struct ResMsg {
    pub from: Client,
    pub msg: String,
}
