'use strict';

const http = require('./http');
const user = require('./user');

/**
 * @param {Variant} variant
 */
function suite(variant) {
  return function () {
    describe('http', function () {
      it('new Client()', http.testNew(variant));
      it('new Client() with wrong options', http.testNewWrong(variant));
      it('request()', http.testReq(variant));
      it('request() with error', http.testReqErr(variant));
      it('request() with a mock server', http.testReqMock(variant));
      it('newHttpAgent() with timeouts', http.testAgentTimeout(variant));
      it('newHttpAgent() with TLS', http.testAgentTls(variant));
    });

    describe('user', function () {
      it('get()', user.testGet(variant));
      it('get() with error', user.testGetErr(variant));
      it('update()', user.testUpdate(variant));
      it('update() with error', user.testUpdateErr(variant));
      it('get() and update() with a mock server', user.testMock(variant));
    });
  };
}

module.exports = {
  suite,
};
