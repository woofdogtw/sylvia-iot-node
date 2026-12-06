'use strict';

module.exports = {
  /**
   * Sylvia-IoT error response codes.
   *
   * @name ErrorCode
   * @readonly
   * @enum {string}
   */
  ErrorCode: {
    Auth: 'err_auth',
    Db: 'err_db',
    IntMsg: 'err_int_msg',
    NotFound: 'err_not_found',
    Param: 'err_param',
    Perm: 'err_perm',
    Rsc: 'err_rsc',
    Unknown: 'err_unknown',
  },
  /**
   * HTTP methods.
   *
   * @name HttpMethod
   * @readonly
   * @enum {string}
   */
  HttpMethod: {
    Delete: 'DELETE',
    Get: 'GET',
    Patch: 'PATCH',
    Post: 'POST',
    Put: 'PUT',
  },
};
